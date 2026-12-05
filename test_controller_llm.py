import unittest
from unittest.mock import patch

from pydantic import ValidationError

from app.controllers.v1 import llm as llm_controller
from app.models.schema import (
    StoryboardRequest,
    VideoScriptRequest,
    VideoSocialMetadataRequest,
    VideoTermsRequest,
)
from app.models.storyboard import Storyboard


class TestLlmController(unittest.TestCase):
    def test_terms_request_bounds_generated_term_count(self):
        """Ordered term prompts must not allocate arbitrary-length examples."""
        self.assertEqual(
            VideoTermsRequest(amount=50, match_materials_to_script=True).amount,
            50,
        )
        for value in (0, -1, 51, None):
            with self.subTest(value=value):
                with self.assertRaises(ValidationError):
                    VideoTermsRequest(
                        amount=value, match_materials_to_script=True
                    )

    def test_generate_video_script_forwards_all_prompt_fields(self):
        """文案接口不能丢失高级提示词或段落数量。"""
        body = VideoScriptRequest(
            video_subject="Coffee",
            video_language="en",
            paragraph_number=2,
            video_script_prompt="Friendly tone",
            custom_system_prompt="Return narration only.",
        )

        with patch.object(
            llm_controller.llm,
            "generate_script",
            return_value="Generated script",
        ) as generate:
            response = llm_controller.generate_video_script(None, body)

        self.assertEqual(
            response,
            {"status": 200, "data": {"video_script": "Generated script"}},
        )
        generate.assert_called_once_with(
            video_subject="Coffee",
            language="en",
            paragraph_number=2,
            video_script_prompt="Friendly tone",
            custom_system_prompt="Return narration only.",
        )

    def test_generate_video_terms_forwards_order_matching_mode(self):
        """素材顺序匹配开关必须继续传递到关键词生成服务。"""
        body = VideoTermsRequest(
            video_subject="Coffee",
            video_script="First beans, then brewing.",
            amount=4,
            match_materials_to_script=True,
        )

        with patch.object(
            llm_controller.llm,
            "generate_terms",
            return_value=["beans", "brewing"],
        ) as generate:
            response = llm_controller.generate_video_terms(None, body)

        self.assertEqual(
            response,
            {"status": 200, "data": {"video_terms": ["beans", "brewing"]}},
        )
        generate.assert_called_once_with(
            video_subject="Coffee",
            video_script="First beans, then brewing.",
            amount=4,
            match_script_order=True,
        )

    def test_generate_social_metadata_returns_service_payload(self):
        """社交平台元数据接口应保持服务层结果的响应结构。"""
        body = VideoSocialMetadataRequest(
            video_subject="Coffee",
            video_script="Morning coffee.",
            language="en",
            platform="youtube_shorts",
        )
        metadata = {
            "title": "Morning Coffee",
            "caption": "Start the day.",
            "hashtags": ["#coffee"],
        }

        with patch.object(
            llm_controller.llm,
            "generate_social_metadata",
            return_value=metadata,
        ) as generate:
            response = llm_controller.generate_video_social_metadata(None, body)

        self.assertEqual(response, {"status": 200, "data": metadata})
        generate.assert_called_once_with(
            video_subject="Coffee",
            video_script="Morning coffee.",
            language="en",
            platform="youtube_shorts",
        )

    def test_generate_video_storyboard_forwards_fields_and_returns_board(self):
        """分镜接口必须把脚本参数传递给分镜服务并原样返回结构化结果。"""
        body = StoryboardRequest(
            video_subject="Coffee",
            video_language="en",
            paragraph_number=2,
            video_script_prompt="Friendly tone",
        )
        board = Storyboard(
            subject="Coffee",
            shots=[
                {
                    "index": 1,
                    "duration": 5,
                    "narration": "Fresh beans.",
                    "visual": "Coffee beans falling.",
                    "keywords": ["coffee beans"],
                },
                {
                    "index": 2,
                    "duration": 4,
                    "narration": "Brewing the coffee.",
                    "visual": "Pouring hot water.",
                    "keywords": ["pouring coffee"],
                },
            ],
        )

        with patch.object(
            llm_controller.storyboard,
            "generate",
            return_value=board,
        ) as generate:
            response = llm_controller.generate_video_storyboard(None, body)

        self.assertEqual(response, {"status": 200, "data": board.model_dump()})
        generate.assert_called_once_with(
            video_subject="Coffee",
            language="en",
            paragraph_number=2,
            video_script_prompt="Friendly tone",
        )

    def test_generate_video_storyboard_returns_503_when_unavailable(self):
        """分镜生成失败必须返回 503，而不是把空结果当成可用分镜。"""
        body = StoryboardRequest(video_subject="Coffee")

        class _FakeRequest:
            class _Headers:
                def get(self, key):
                    return None

            headers = _Headers()

        with patch.object(
            llm_controller.storyboard,
            "generate",
            return_value=None,
        ):
            with self.assertRaises(llm_controller.HttpException) as ctx:
                llm_controller.generate_video_storyboard(_FakeRequest(), body)

        self.assertEqual(ctx.exception.status_code, 503)


if __name__ == "__main__":
    unittest.main()
