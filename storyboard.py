"""结构化分镜生成。

默认视频链路仍走纯文案。只有调用方明确生成分镜时才走这里。提示词和解析
放在本模块，复用 llm 的请求、代码围栏剥离、嵌入 JSON 提取和重试次数，
避免再把一段长提示词塞进 llm.py。校验失败会重试；重试耗尽返回 None，
调用方按文案阶段失败处理，不把半截 JSON 当成文案。
"""

import json

from loguru import logger

from app.models.storyboard import Storyboard
from app.services import llm

_STORYBOARD_EXAMPLE = {
    "shots": [
        {
            "index": 1,
            "duration": 5,
            "narration": "...",
            "visual": "...",
            "keywords": ["ocean sunrise"],
        }
    ]
}


def generate(
    video_subject: str,
    language: str = "",
    paragraph_number: int = 1,
    video_script_prompt: str = "",
    app_config=None,
) -> Storyboard | None:
    """生成并校验一条分镜。

    镜头条数等于 paragraph_number。台词语言跟随 language（即请求里的
    video_language）；为空时与视频主题一致。检索词固定为英文。
    模型不可用或重试后仍无法通过校验时返回 None。
    """
    subject = (video_subject or "").strip()
    if not subject:
        logger.error("failed to generate storyboard: video subject is empty")
        return None

    shot_count = llm._normalize_script_paragraph_number(paragraph_number)
    script_prompt = llm._limit_script_text(
        video_script_prompt, llm.MAX_SCRIPT_PROMPT_LENGTH, "video_script_prompt"
    )
    prompt = _build_prompt(
        video_subject=subject,
        language=(language or "").strip(),
        shot_count=shot_count,
        video_script_prompt=script_prompt,
    )
    logger.info(
        "generating storyboard: "
        f"subject={subject}, paragraph_number={shot_count}, "
        f"has_custom_prompt={bool(script_prompt)}"
    )

    for attempt in range(llm._max_retries):
        response = ""
        payload = None
        try:
            response = llm._generate_response(prompt, app_config=app_config)
            if isinstance(response, str) and response.startswith("Error: "):
                # 与 generate_terms 相同：Provider 错误文案不是分镜，立即失败，
                # 避免任务层把非空字符串当成可用文案。
                logger.error(f"failed to generate storyboard: {response}")
                return None
            payload = json.loads(llm._strip_code_fence(response))
        except Exception as exc:
            logger.warning(f"failed to generate storyboard: {exc}")
            if response:
                try:
                    payload = llm._extract_embedded_json(response, "{")
                except ValueError as extract_exc:
                    logger.warning(f"failed to generate storyboard: {extract_exc}")

        storyboard = _storyboard_from_payload(payload, subject, shot_count)
        if storyboard is not None:
            logger.success(f"completed: \n{storyboard.model_dump()}")
            return storyboard
        if attempt < llm._max_retries - 1:
            logger.warning(
                f"failed to generate storyboard, trying again... {attempt + 1}"
            )

    logger.error("failed to generate storyboard after retries")
    return None


def to_video_script(storyboard: Storyboard) -> str:
    """按镜序用空行拼接台词，供现有配音和字幕继续使用。"""
    return "\n\n".join(shot.narration for shot in storyboard.shots)


def to_video_terms(storyboard: Storyboard) -> list[str]:
    """每镜只取第一条关键词，并保持镜序。

    其余关键词留在分镜对象里，不进入素材搜索，避免关键词数量超过镜数。
    """
    return [shot.keywords[0] for shot in storyboard.shots]


def _build_prompt(
    video_subject: str,
    language: str,
    shot_count: int,
    video_script_prompt: str,
) -> str:
    if language:
        narration_language = f"Write every narration and visual in this language: {language}."
    else:
        narration_language = (
            "Write every narration and visual in the same language as the video subject."
        )
    example = json.dumps(_STORYBOARD_EXAMPLE, ensure_ascii=False)
    prompt = f"""
# Role: Video Storyboard Generator

## Goals:
Create a shot-by-shot storyboard for a video about the given subject.

## Constrains:
1. Return one JSON object and nothing else. Do not use markdown.
2. The object must contain a "shots" array with exactly {shot_count} items.
3. Each shot has "index", "duration", "narration", "visual", and "keywords".
4. "index" is an integer. The first shot is 1, and each following shot increases by 1.
5. "duration" is an integer number of seconds from 1 to 15.
6. "narration" is the spoken line for that shot and must not be empty. Do not include labels such as "voiceover" or "narrator".
7. "visual" is a concrete description of the picture and must not be empty.
8. "keywords" is an array of 1 to 3 non-empty English stock-video search phrases. Use English even when the narration is in another language.
9. {narration_language}
10. Do not copy the example text. Do not mention this prompt, the shot count, or the JSON format in the narration.

## Output Example:
{example}

## Context:
### Video Subject
{video_subject}
""".strip()
    if video_script_prompt:
        prompt += f"""

# Additional User Requirements:
{video_script_prompt}
""".rstrip()
    return prompt


def _storyboard_from_payload(payload, subject: str, shot_count: int) -> Storyboard | None:
    """把解析出的 JSON 收成 Storyboard。不合法时返回 None，由外层重试。"""
    if payload is None:
        return None
    try:
        if not isinstance(payload, dict):
            raise ValueError("storyboard response is not a JSON object")
        # 示例不要求模型回传 subject。产物里的主题以本次请求为准。
        data = dict(payload)
        data["subject"] = subject
        storyboard = Storyboard.model_validate(data)
        if len(storyboard.shots) != shot_count:
            raise ValueError(
                "storyboard shot count does not match paragraph_number: "
                f"{len(storyboard.shots)} != {shot_count}"
            )
    except Exception as exc:
        logger.warning(f"failed to generate storyboard: {exc}")
        return None
    return storyboard
