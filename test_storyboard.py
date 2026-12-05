"""结构化分镜（storyboard）的假 LLM 测试。

覆盖三类分支：
1. 解析：JSON 直接解析、代码围栏剥离、嵌入 JSON 恢复、Provider 错误文案、重试耗尽。
2. 校验失败：分镜模型字段 / 索引 / 镜头数校验、StoryboardRequest 请求边界、生成失败返回 None。
3. 任务编排：use_storyboard 脚本阶段、分镜投影关键词、缺少文案时回退 generate_script。
"""

import json
import sys as _sys
import types as _types
import unittest
from unittest.mock import patch

from pydantic import ValidationError

from app.models.schema import StoryboardRequest, VideoParams
from app.models.storyboard import Storyboard, StoryboardShot
from app.services import llm, storyboard
from app.services.state import MemoryState


# app.services.task 在模块层会导入 material / video / voice，它们又依赖
# moviepy / khatt / edge_tts 等生产依赖。这些依赖在此环境缺失，因此仅在
# 导入失败时注入属性占位符存根，好让 task 模块能够被导入并测试其编排
# 分支；存根不参与任何断言，也不替换任务编排逻辑本身。CI 会安装真实
# 依赖，首次导入会直接成功，不会注入任何存根，也就不会污染其它测试。
def _install_optional_stubs() -> None:
    def _module(dotted: str, package: bool = False) -> None:
        mod = _types.ModuleType(dotted)
        # 任意缺失属性都返回占位符 object，覆盖 `from x import Y` 与
        # `module.Attr` 注解等模块层引用，避免逐个枚举符号。
        mod.__getattr__ = lambda name: object  # type: ignore[attr-defined]
        if package:
            mod.__path__ = []  # type: ignore[attr-defined]
        _sys.modules[dotted] = mod

    for package in (
        "moviepy",
        "moviepy.video",
        "moviepy.video.io",
        "moviepy.video.tools",
        "moviepy.audio",
        "moviepy.audio.io",
        "khatt",
        "edge_tts",
    ):
        _module(package, package=True)
    for leaf in (
        "moviepy.tools",
        "moviepy.video.io.VideoFileClip",
        "moviepy.audio.io.AudioFileClip",
        "moviepy.video.tools.subtitles",
        "khatt.fonts",
        "khatt.video",
        "edge_tts.srt_composer",
    ):
        _module(leaf)


try:
    from app.services import task as tm  # noqa: E402
except ImportError:
    _install_optional_stubs()
    from app.services import task as tm  # noqa: E402


def _shot(index=1, duration=5, narration="Fresh beans.", visual="Coffee beans.", keywords=("coffee beans",)):
    return StoryboardShot(
        index=index,
        duration=duration,
        narration=narration,
        visual=visual,
        keywords=list(keywords),
    )


def _board(subject="Coffee", shot_count=2):
    return Storyboard(
        subject=subject,
        shots=[
            StoryboardShot(
                index=index + 1,
                duration=5,
                narration=f"Narration {index + 1}.",
                visual=f"Visual {index + 1}.",
                keywords=[f"keyword {index + 1}", f"alt {index + 1}"],
            )
            for index in range(shot_count)
        ],
    )


def _payload(subject="Coffee", shot_count=2):
    return {
        "shots": [
            {
                "index": index + 1,
                "duration": 5,
                "narration": f"Narration {index + 1}.",
                "visual": f"Visual {index + 1}.",
                "keywords": [f"keyword {index + 1}"],
            }
            for index in range(shot_count)
        ]
    }


class TestStoryboardGenerate(unittest.TestCase):
    """假 LLM 覆盖 storyboard.generate 的解析与重试分支。"""

    def test_empty_subject_returns_none_without_llm_call(self):
        with patch.object(llm, "_generate_response") as generate:
            result = storyboard.generate(video_subject="   ")

        generate.assert_not_called()
        self.assertIsNone(result)

    def test_valid_json_returns_storyboard(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(_payload()),
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=2)

        self.assertIsInstance(result, Storyboard)
        self.assertEqual(len(result.shots), 2)
        self.assertEqual(result.subject, "Coffee")
        generate.assert_called_once()
        self.assertIn("Coffee", generate.call_args.args[0])

    def test_language_is_forwarded_to_prompt(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(_payload(shot_count=1)),
        ) as generate:
            storyboard.generate(video_subject="咖啡", language="en", paragraph_number=1)

        self.assertIn("this language: en", generate.call_args.args[0])

    def test_no_language_falls_back_to_subject_language(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(_payload(shot_count=1)),
        ) as generate:
            storyboard.generate(video_subject="咖啡", paragraph_number=1)

        self.assertIn("same language as the video subject", generate.call_args.args[0])

    def test_code_fence_is_stripped_before_parse(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value="```json\n" + json.dumps(_payload(shot_count=1)) + "\n```",
        ):
            result = storyboard.generate(video_subject="Coffee", paragraph_number=1)

        self.assertIsInstance(result, Storyboard)
        self.assertEqual(len(result.shots), 1)

    def test_embedded_json_in_prose_is_recovered(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value="Here is the storyboard: " + json.dumps(_payload(shot_count=1)),
        ):
            result = storyboard.generate(video_subject="Coffee", paragraph_number=1)

        self.assertIsInstance(result, Storyboard)
        self.assertEqual(len(result.shots), 1)

    def test_provider_error_returns_none_immediately_without_retry(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value="Error: invalid API key",
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=2)

        self.assertIsNone(result)
        # Provider 错误文案不是分镜，应立即失败，不进入重试。
        self.assertEqual(generate.call_count, 1)

    def test_invalid_json_retries_until_exhausted(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value="not json at all",
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=2)

        self.assertIsNone(result)
        self.assertEqual(generate.call_count, llm._max_retries)

    def test_wrong_shot_count_retries_until_exhausted(self):
        # 请求 1 个镜头，模型返回 2 个，校验失败后应重试耗尽再返回 None。
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(_payload(shot_count=2)),
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=1)

        self.assertIsNone(result)
        self.assertEqual(generate.call_count, llm._max_retries)

    def test_invalid_storyboard_content_retries_until_exhausted(self):
        invalid = _payload(shot_count=1)
        invalid["shots"][0]["narration"] = ""
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(invalid),
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=1)

        self.assertIsNone(result)
        self.assertEqual(generate.call_count, llm._max_retries)

    def test_non_dict_payload_retries_until_exhausted(self):
        with patch.object(
            llm,
            "_generate_response",
            return_value=json.dumps(["coffee", "brewing"]),
        ) as generate:
            result = storyboard.generate(video_subject="Coffee", paragraph_number=1)

        self.assertIsNone(result)
        self.assertEqual(generate.call_count, llm._max_retries)

    def test_to_video_script_joins_narrations(self):
        board = _board()
        self.assertEqual(
            storyboard.to_video_script(board),
            "Narration 1.\n\nNarration 2.",
        )

    def test_to_video_terms_takes_first_keyword_per_shot(self):
        board = _board()
        self.assertEqual(storyboard.to_video_terms(board), ["keyword 1", "keyword 2"])


class TestStoryboardModelValidation(unittest.TestCase):
    """校验失败分支：分镜模型与请求模型必须拒绝非法输入。"""

    def test_shot_rejects_blank_narration_and_visual(self):
        for field, value in (("narration", ""), ("visual", "   ")):
            with self.subTest(field=field):
                with self.assertRaises(ValidationError):
                    _shot(index=1, **{field: value})

    def test_shot_rejects_blank_keyword(self):
        with self.assertRaises(ValidationError):
            _shot(keywords=("  ",))

    def test_shot_rejects_keyword_count_out_of_bounds(self):
        with self.assertRaises(ValidationError):
            _shot(keywords=())  # 少于 1 个
        with self.assertRaises(ValidationError):
            _shot(keywords=("a", "b", "c", "d"))  # 多于 3 个

    def test_shot_rejects_duration_out_of_bounds(self):
        with self.assertRaises(ValidationError):
            _shot(duration=0)
        with self.assertRaises(ValidationError):
            _shot(duration=16)

    def test_shot_rejects_index_below_one(self):
        with self.assertRaises(ValidationError):
            _shot(index=0)

    def test_storyboard_rejects_blank_subject(self):
        with self.assertRaises(ValidationError):
            Storyboard(subject="   ", shots=[_shot()])

    def test_storyboard_rejects_empty_shots(self):
        with self.assertRaises(ValidationError):
            Storyboard(subject="Coffee", shots=[])

    def test_storyboard_indexes_must_start_at_one_and_be_consecutive(self):
        with self.assertRaises(ValidationError):
            Storyboard(subject="Coffee", shots=[_shot(index=2), _shot(index=3)])
        with self.assertRaises(ValidationError):
            Storyboard(subject="Coffee", shots=[_shot(index=1), _shot(index=3)])

    def test_storyboard_request_bounds(self):
        with self.assertRaises(ValidationError):
            StoryboardRequest(video_subject="Coffee", paragraph_number=0)
        with self.assertRaises(ValidationError):
            StoryboardRequest(video_subject="Coffee", paragraph_number=11)
        with self.assertRaises(ValidationError):
            StoryboardRequest(
                video_subject="Coffee", video_script_prompt="x" * 2001
            )
        # 缺少必填 video_subject 也应被拒绝。
        with self.assertRaises(ValidationError):
            StoryboardRequest()


class TestStoryboardTaskOrchestration(unittest.TestCase):
    """任务编排分支：use_storyboard 与脚本/关键词阶段的协作。"""

    def test_generate_storyboard_forwards_params(self):
        board = _board()
        params = VideoParams(
            video_subject="Coffee",
            video_language="zh-CN",
            paragraph_number=2,
            video_script_prompt="语气轻松",
        )
        with patch.object(
            storyboard, "generate", return_value=board
        ) as generate:
            result = tm.generate_storyboard("task-id", params)

        self.assertIs(result, board)
        generate.assert_called_once_with(
            video_subject="Coffee",
            language="zh-CN",
            paragraph_number=2,
            video_script_prompt="语气轻松",
        )

    def test_generate_storyboard_returns_none_when_unavailable(self):
        params = VideoParams(video_subject="Coffee")
        with patch.object(storyboard, "generate", return_value=None):
            self.assertIsNone(tm.generate_storyboard("task-id", params))

    def test_start_use_storyboard_none_fails_at_script_stage(self):
        """分镜生成失败必须把任务标记为 script 失败，不把半截 JSON 当文案。"""
        params = VideoParams(video_subject="Coffee", use_storyboard=True)
        state = MemoryState()
        with (
            patch.object(storyboard, "generate", return_value=None),
            patch.object(tm.sm, "state", state),
        ):
            result = tm.start("task-id", params, stop_at="script")

        self.assertEqual(result["state"], tm.const.TASK_STATE_FAILED)
        self.assertEqual(result["failed_stage"], "script")
        self.assertIn("storyboard", result["error"])

    def test_start_use_storyboard_projects_script_and_terms_without_llm(self):
        """开启分镜且无自填文案时，脚本由分镜台词投影，关键词由分镜检索词投影，
        不再调用 generate_script / generate_terms。"""
        board = _board()
        params = VideoParams(
            video_subject="Coffee",
            use_storyboard=True,
            video_source="pexels",
        )
        state = MemoryState()
        with (
            patch.object(storyboard, "generate", return_value=board),
            patch.object(tm, "generate_script") as generate_script,
            patch.object(tm, "generate_terms") as generate_terms,
            patch.object(tm, "save_script_data"),
            patch.object(tm.sm, "state", state),
        ):
            result = tm.start("task-id", params, stop_at="terms")

        generate_script.assert_not_called()
        generate_terms.assert_not_called()
        self.assertEqual(
            result,
            {
                "script": "Narration 1.\n\nNarration 2.",
                "terms": ["keyword 1", "keyword 2"],
            },
        )

    def test_start_use_storyboard_with_user_script_falls_back_to_generate_script(self):
        """用户已自填文案时不启用分镜，应走 generate_script 路径。"""
        params = VideoParams(
            video_subject="Coffee",
            use_storyboard=True,
            video_script="user script",
        )
        with (
            patch.object(storyboard, "generate") as generate_storyboard,
            patch.object(tm, "generate_script", return_value="脚本") as generate_script,
        ):
            result = tm.start("task-id", params, stop_at="script")

        generate_storyboard.assert_not_called()
        generate_script.assert_called_once()
        self.assertEqual(result, {"script": "脚本"})


if __name__ == "__main__":
    unittest.main()
