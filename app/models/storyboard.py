"""结构化分镜的数据契约。

JSON 键使用英文，和 script / search_terms 一致。校验失败时由 Pydantic
直接拒绝，调用方不应把半截 JSON 当成文案。镜头条数与现有
paragraph_number 一样限制在 1 到 10，不另设计数字段。
"""

from pydantic import BaseModel, Field, field_validator, model_validator

# 与 API 请求里 video_clip_duration 的上限一致。
MIN_SHOT_DURATION_SECONDS = 1
MAX_SHOT_DURATION_SECONDS = 15
MIN_SHOT_COUNT = 1
MAX_SHOT_COUNT = 10
MIN_SHOT_KEYWORDS = 1
MAX_SHOT_KEYWORDS = 3


def _required_text(value: str) -> str:
    text = value.strip()
    if not text:
        raise ValueError("must not be empty")
    return text


class StoryboardShot(BaseModel):
    """一个镜头：序号、时长、台词、画面和 1 到 3 个检索词。"""

    index: int = Field(ge=1)
    duration: int = Field(
        ge=MIN_SHOT_DURATION_SECONDS,
        le=MAX_SHOT_DURATION_SECONDS,
    )
    narration: str
    visual: str
    keywords: list[str] = Field(
        min_length=MIN_SHOT_KEYWORDS,
        max_length=MAX_SHOT_KEYWORDS,
    )

    @field_validator("narration", "visual")
    @classmethod
    def _reject_blank_text(cls, value: str) -> str:
        return _required_text(value)

    @field_validator("keywords")
    @classmethod
    def _reject_blank_keywords(cls, value: list[str]) -> list[str]:
        return [_required_text(keyword) for keyword in value]


class Storyboard(BaseModel):
    """一条视频的分镜。shots 的 index 必须从 1 起连续递增。"""

    subject: str
    shots: list[StoryboardShot] = Field(
        min_length=MIN_SHOT_COUNT,
        max_length=MAX_SHOT_COUNT,
    )

    @field_validator("subject")
    @classmethod
    def _reject_blank_subject(cls, value: str) -> str:
        return _required_text(value)

    @model_validator(mode="after")
    def _indexes_start_at_one_and_increase_by_one(self) -> "Storyboard":
        indexes = [shot.index for shot in self.shots]
        expected = list(range(1, len(self.shots) + 1))
        if indexes != expected:
            raise ValueError(
                "shot indexes must be consecutive integers starting at 1"
            )
        return self
