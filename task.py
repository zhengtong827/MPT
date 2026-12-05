# -*- coding: utf-8 -*-
# =============================================================================
# MoneyPrinterTurbo 编排核心：app/services/task.py（逐句中文注释版）
# 职责：串联“文案 → 关键词 → 配音 → 字幕 → 素材 → 合成成片 → 跨平台发布”整条流水线
# 说明：注释只解释作用，不改变原有代码逻辑；函数名、参数名保持原样。
# =============================================================================

import json                          # 读写 script.json 等结构化数据
import math                          # 数值比较（时长、音量等）
import os                            # 操作系统接口（路径、进程、文件判断）
import socket                        # 获取主机名，用于标记发布任务所属机器
import tempfile                      # 生成临时文件（音频导出场景）
import threading                     # 线程锁、信号量（发布并发控制）
import time                          # 时间戳、重试等待
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor  # 异步发布线程池与 Future 对象
from functools import partial        # 偏函数，用于给完成回调绑定 task_id
from os import path                  # 路径拼接/判断（basename、join、realpath 等）
from uuid import uuid4               # 生成随机标识，拼进进程 owner 串

from loguru import logger            # 日志库

from app.config import config                 # 全局配置（监听端口、开关、供应商 Key 等）
from app.models import const                  # 任务状态、发布状态等常量
from app.models.schema import VideoConcatMode, VideoParams  # 拼接模式枚举、任务参数数据结构
from app.services import bgm as bgm_service   # 配乐总服务（判断是否启用 BGM）

# 各类素材/配音/字幕/生成供应商模块，按需在流水线中调用
from app.services import (
    aigei,
    codex_image,
    codex_oauth,
    elevenlabs_music,
    generation_progress,
    infistar_video,
    jalapeno_video,
    llm,
    loomloom,
    material,
    metaso_minimax,
    muapi,
    ofox,
    sonilo,
    storyboard,
    subtitle,
    task_artifacts,
    twelvelabs,
    useapi,
    video,
    volcengine_seedance,
    voice,
)
from app.services import upload_post   # 跨平台上传发布服务
from app.services import state as sm    # 任务状态存取（内存或 Redis）
from app.utils import file_security, utils            # 路径安全校验、通用工具函数
from app.utils.subtitle_writer import staged_subtitle_file  # 字幕临时文件上下文管理器

# -----------------------------------------------------------------------------
# 跨平台发布：独立线程池 + 信号量限流
# 发布可能耗时数分钟，不能占用视频生成任务的并发名额；
# 固定大小线程池把发布吞吐控制在可控范围，成片生成后可立即进入完成状态。
# -----------------------------------------------------------------------------
_cross_post_executor = ThreadPoolExecutor(
    max_workers=2,                          # 发布线程数固定为 2
    thread_name_prefix="mpt-cross-post",    # 线程名前缀，便于排查
)
# 待排队发布任务的上限，可在配置里覆盖，至少为 1
_cross_post_max_pending_tasks = max(
    1,
    int(config.app.get("upload_post_max_pending_tasks", 10)),
)
# 有界信号量：控制同时处于“待发布/发布中”的任务数量
_cross_post_slots = threading.BoundedSemaphore(_cross_post_max_pending_tasks)
# 保护发布 Future 注册表的可重入锁
_cross_post_registry_lock = threading.RLock()
# 注册表：task_id -> Future，记录本进程持有的发布任务
_cross_post_futures: dict[str, Future] = {}
# 当前进程的唯一 owner 标识：主机名:进程号:随机串，用于跨重启判断任务归属
_cross_post_process_owner = f"{socket.gethostname()}:{os.getpid()}:{uuid4().hex}"

# 仍视为“活动中”的发布状态集合：待发布、发布中
_ACTIVE_CROSS_POST_STATES = {
    const.CROSS_POST_STATE_PENDING,
    const.CROSS_POST_STATE_PROCESSING,
}
# 发布状态写入：最大尝试次数与每次重试间隔（秒）
_CROSS_POST_STATE_WRITE_ATTEMPTS = 3
_CROSS_POST_STATE_RETRY_DELAY_SECONDS = 0.1
# 任务失败状态写入：最大尝试次数与重试间隔
_TASK_FAILURE_STATE_WRITE_ATTEMPTS = 3
_TASK_FAILURE_STATE_RETRY_DELAY_SECONDS = 0.1
# LoomLoom 付费运行记录写入：最大尝试次数与重试间隔
_LOOMLOOM_STATE_WRITE_ATTEMPTS = 3
_LOOMLOOM_STATE_RETRY_DELAY_SECONDS = 0.1
# 发布在完成前被中断时使用的固定错误文案
_INTERRUPTED_CROSS_POST_ERROR = (
    "cross-posting was interrupted before the process completed"
)

# 上传平台 ID → llm.py 能接受的社交平台名 映射表
_CROSS_POST_SOCIAL_PLATFORMS = {
    "tiktok": "tiktok",
    "instagram": "instagram_reels",
    "facebook": "facebook_reels",
}

# -----------------------------------------------------------------------------
# 视频配乐供应商注册表
# 每个供应商只需实现 is_enabled 和 generate_bgm；
# 供应商差异（文件后缀、异常类型、WebUI 告警码）集中在这里配置，
# 任务编排、0 音量短路、失败降级全部复用同一路径，便于后续新增供应商。
# -----------------------------------------------------------------------------
_VIDEO_MUSIC_PROVIDERS = {
    "sonilo": {
        "service": sonilo,                       # 对应服务模块
        "error_type": sonilo.SoniloError,        # 该供应商抛出的异常类型
        "suffix": ".m4a",                        # 生成配乐的文件后缀
        "warning_code": "sonilo_bgm_failed",     # 失败时写入的告警码
        "display_name": "Sonilo",                # 展示给用户的名称
    },
    "elevenlabs": {
        "service": elevenlabs_music,
        "error_type": elevenlabs_music.ElevenLabsMusicError,
        "suffix": ".mp3",
        "warning_code": "elevenlabs_bgm_failed",
        "display_name": "ElevenLabs",
    },
}

# 受支持的素材来源白名单（用于预检，防止传入未知来源）
_SUPPORTED_VIDEO_SOURCES = frozenset({
    "pexels", "pixabay", "coverr", "aigei", "local", "wavespeed",
    "volcengine_seedance", "ofox", "metaso_minimax", "muapi", "useapi",
    "loomloom", "openai_image", "codex_image", "useapi_image", "infistar",
    "jalapeno",
})


def _get_video_music_prompt(params: VideoParams) -> str:
    """
    读取当前视频配乐供应商实际使用的提示词。
    新任务统一使用供应商无关字段；旧 Sonilo CLI 参数和历史任务仍可能只有
    ``sonilo_bgm_prompt``，因此仅在 Sonilo 通用字段为空时读取旧字段。
    """
    # 优先取通用配乐提示词，去掉首尾空白
    prompt = str(params.video_music_prompt or "").strip()
    # 若是 Sonilo 且通用字段为空，回退读取旧的专属字段
    if params.bgm_type == "sonilo" and not prompt:
        prompt = str(params.sonilo_bgm_prompt or "").strip()
    return prompt


def is_task_busy(task: dict | None) -> bool:
    """判断任务是否仍在生成或发布，供所有删除入口复用。"""
    # 空任务直接视为不忙碌
    if not task:
        return False
    state = task.get("state")
    try:
        state = int(state)        # 尝试把状态转成整数
    except (TypeError, ValueError):
        # 注释原意：无法解析状态时保守视为忙碌，避免删除仍在运行/发布的任务
        # （旧 Redis 快照或遗留调用方可能把状态存成字符串）。
        return True
    # 视频生成中，或跨平台发布处于活动态，都算忙碌
    return (
        state == const.TASK_STATE_PROCESSING
        or task.get("cross_post_state") in _ACTIVE_CROSS_POST_STATES
    )


def _register_cross_post_future(task_id: str, future: Future) -> None:
    """登记当前进程持有的发布 Future，供启动恢复和测试判断真实运行状态。"""
    with _cross_post_registry_lock:                 # 加锁保护注册表
        _cross_post_futures[task_id] = future       # 记录该任务的 Future


def _unregister_cross_post_future(task_id: str, future: Future | None = None) -> None:
    """仅移除匹配的 Future，避免旧回调误删同任务后续注册的新工作。"""
    with _cross_post_registry_lock:
        current = _cross_post_futures.get(task_id)          # 取当前注册的 Future
        # 不存在，或与传入的不是同一个对象，则不动
        if current is None or (future is not None and current is not future):
            return
        _cross_post_futures.pop(task_id, None)              # 匹配才移除


def _is_cross_post_active_in_process(task_id: str) -> bool:
    """判断当前进程是否仍持有未结束的发布任务。"""
    with _cross_post_registry_lock:
        future = _cross_post_futures.get(task_id)
        # 存在 Future 且尚未结束，即为活动
        return future is not None and not future.done()


def _is_windows_process_alive(process_id: int) -> bool:
    """通过只读 Win32 API 判断进程状态，避免用 os.kill 误终止进程。"""
    import ctypes  # 按需导入 Windows 原生接口库

    process_query_limited_information = 0x1000  # OpenProcess 权限：仅查询有限信息
    still_active = 259                          # 退出码 STILL_ACTIVE：进程仍在运行
    error_access_denied = 5                      # 错误码：访问被拒绝
    error_invalid_parameter = 87                # 错误码：参数无效（通常表示进程不存在）

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)  # 加载系统 kernel32 动态库

    # 显式声明 OpenProcess 的参数类型与返回类型，避免 64 位句柄被截断
    kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
    kernel32.OpenProcess.restype = ctypes.c_void_p
    # 声明 GetExitCodeProcess 的签名：句柄 + 指向 DWORD 的指针
    kernel32.GetExitCodeProcess.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_ulong),
    ]
    kernel32.GetExitCodeProcess.restype = ctypes.c_int
    # 声明 CloseHandle 的签名
    kernel32.CloseHandle.argtypes = [ctypes.c_void_p]
    kernel32.CloseHandle.restype = ctypes.c_int

    # 以“仅查询”权限打开目标进程句柄，不发送任何信号
    handle = kernel32.OpenProcess(
        process_query_limited_information,
        False,
        process_id,
    )
    if not handle:  # 打开失败
        error_code = ctypes.get_last_error()
        if error_code == error_invalid_parameter:
            return False   # 参数无效 → 进程不存在
        if error_code == error_access_denied:
            # 进程存在但无查询权限：保守视为存活，避免误回收其它账户的任务
            return True
        # 其它错误：记录告警并保守视为存活
        logger.warning(
            "failed to open cross-post owner process on Windows, "
            f"process_id: {process_id}, error_code: {error_code}"
        )
        return True
    try:
        exit_code = ctypes.c_ulong()  # 接收退出码
        # 读取进程退出码
        if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
            error_code = ctypes.get_last_error()
            logger.warning(
                "failed to read cross-post owner process state on Windows, "
                f"process_id: {process_id}, error_code: {error_code}"
            )
            return True  # 读取失败保守视为存活
        # 退出码仍为 STILL_ACTIVE 即进程存活
        return exit_code.value == still_active
    finally:
        kernel32.CloseHandle(handle)  # 无论成败都关闭句柄


def _is_cross_post_owner_alive(owner: str | None) -> bool:
    """判断持久化发布任务的本机进程是否仍存在。"""
    if not owner:  # 没有 owner 信息 → 视为不存在
        return False
    try:
        # owner 格式：主机名:进程ID:随机串，按前两个冒号切分
        hostname, process_id_text, _ = owner.split(":", 2)
        process_id = int(process_id_text)
    except (TypeError, ValueError):
        logger.warning(f"invalid cross-post owner metadata: {owner}")
        return False
    # 无法可靠探测其它主机进程；共享 Redis 的多主机部署中保守视为仍在运行，
    # 避免当前节点误删另一节点正在读取的视频文件。
    if hostname != socket.gethostname():
        return True
    # 走到这里说明注册表已无对应 Future；即使 owner 就是当前进程，也视为已中断，
    # 覆盖“终态写入持续失败、Future 已结束”的场景。
    if process_id == os.getpid():
        return False
    # Windows 的 os.kill(pid, 0) 与 POSIX 语义不同，可能直接终止目标进程，
    # 因此改用只读 Win32 API。
    if os.name == "nt":
        return _is_windows_process_alive(process_id)
    # POSIX 系统：用 kill(pid, 0) 做存在性探测（不发信号）
    try:
        os.kill(process_id, 0)
    except ProcessLookupError:
        return False   # 进程不存在
    except PermissionError:
        return True    # 无权限但进程存在 → 保守视为存活
    except OSError as exc:
        logger.warning(
            f"failed to inspect cross-post owner process, owner: {owner}, error: {exc}"
        )
        return True
    return True


def _mark_task_failed(
    task_id: str,
    stage: str,
    error: str,
    details: dict | None = None,
) -> dict:
    """记录结构化失败信息，并保留任务失败前已经到达的进度。"""
    existing_task = None
    try:
        existing_task = sm.state.get_task(task_id)  # 先读已有任务状态
    except Exception as exc:
        logger.warning(f"failed to read task state before failure update: {exc}")

    # 具体服务函数通常比编排层拥有更准确的错误原因；
    # 后续空结果检查不能再用通用文案覆盖它，否则调用方只能看到模糊信息。
    if (
        existing_task
        and existing_task.get("state") == const.TASK_STATE_FAILED
        and existing_task.get("error")
    ):
        return existing_task  # 已有更准确的失败记录，直接返回不覆盖

    message = str(error or "unknown task error").strip()       # 规整错误文案
    progress = int((existing_task or {}).get("progress", 0) or 0)  # 保留失败前进度
    logger.error(f"task failed, task_id: {task_id}, stage: {stage}, error: {message}")

    # 组装失败状态结构
    failure = {
        "task_id": task_id,
        "state": const.TASK_STATE_FAILED,
        "progress": progress,
        "failed_stage": stage,
        "error": message,
    }

    # 保留远端任务 ID、已完成批次产物、告警等非敏感字段，便于恢复与排障；
    # 新一次重试前这些字段会被重置。
    failure_details = {
        key: existing_task[key]
        for key in ("error_key", "error_params", "videos", "combined_videos", "warnings", "failed_video_index",
                    "generation_activity", "generation_started_at", "generation_submitted_at")
        if existing_task and key in existing_task
    }
    # 调用方传入的补充字段并入，但不能覆盖统一的状态/进度/错误结构
    failure_details.update({
        key: value for key, value in dict(details or {}).items() if key not in failure
    })
    failure.update(failure_details)

    # 拆分出除 task_id 外待写入状态的字段
    fields = {key: value for key, value in failure.items() if key != "task_id"}
    # 有限重试写入失败状态
    for attempt in range(_TASK_FAILURE_STATE_WRITE_ATTEMPTS):
        try:
            if attempt == 0:
                sm.state.update_task(task_id, **fields)   # 首次全量更新
            else:
                # 丢确认可能意味着首次已写成功；重试只 patch 已有记录，
                # 避免把用户已删除的任务“复活”。
                sm.state.patch_task(task_id, **fields)
            break
        except Exception as exc:
            if attempt + 1 == _TASK_FAILURE_STATE_WRITE_ATTEMPTS:
                logger.exception(
                    f"failed to persist task failure, task_id: {task_id}, error: {exc}"
                )
            else:
                time.sleep(_TASK_FAILURE_STATE_RETRY_DELAY_SECONDS)

    # 状态后端全写失败时，仍把已完成文件快照通过返回值带给调用方，避免唯一留存丢失。
    return failure


def _stage_progress_reporter(task_id: str, stage_start: float, stage_end: float):
    """
    返回一个回调，把阶段内 0~1 的完成比例换算成任务进度并写入状态。
    流水线原先只在阶段边界更新进度，下载素材、处理片段这类耗时阶段期间
    进度条完全不动，用户无法区分仍在运行与已经卡死。进度只是展示信息：
    比例无法解析时忽略，状态后端写入失败时只记录日志，不能因此中断下载或合成。
    """
    def report(fraction) -> None:
        try:
            fraction = max(0.0, min(1.0, float(fraction)))  # 限制在 [0,1]
        except (TypeError, ValueError):
            return  # 比例非法则忽略本次回调
        try:
            # 按阶段区间线性换算成整条任务进度并写入
            sm.state.update_task(
                task_id,
                state=const.TASK_STATE_PROCESSING,
                progress=stage_start + (stage_end - stage_start) * fraction,
            )
        except Exception as exc:
            logger.warning(
                f"failed to update task progress: task_id={task_id}, "
                f"error={type(exc).__name__}, detail={exc}"
            )
    return report  # 返回闭包回调


def generate_script(task_id, params):
    """阶段 1：生成视频文案。"""
    logger.info("\n\n## generating video script")
    video_script = params.video_script.strip()  # 取用户已填文案
    if not video_script:
        # 没有现成文案 → 调用大模型按主题/语言/段落数生成
        video_script = llm.generate_script(
            video_subject=params.video_subject,
            language=params.video_language,
            paragraph_number=params.paragraph_number,
            video_script_prompt=params.video_script_prompt,
            custom_system_prompt=params.custom_system_prompt,
        )
    else:
        logger.debug(f"video script: \n{video_script}")

    if not video_script:  # 文案为空 → 标记失败
        _mark_task_failed(task_id, "script", "failed to generate video script")
        return None
    return video_script


def generate_storyboard(task_id, params):
    """阶段 1（可选）：生成结构化分镜，供文案和检索词共同投影。

    只有用户没有自填文案且显式开启 use_storyboard 时才会走到这里。分镜生成
    失败返回 None，由调用方按文案阶段失败处理，不把半截 JSON 当成文案。
    """
    logger.info("\n\n## generating video storyboard")
    board = storyboard.generate(
        video_subject=params.video_subject,
        language=(params.video_language or "").strip(),
        paragraph_number=params.paragraph_number,
        video_script_prompt=params.video_script_prompt,
    )
    if board is None:
        return None
    logger.debug(f"video storyboard: {board.model_dump()}")
    return board


def generate_terms(task_id, params, video_script):
    """阶段 2：生成素材搜索关键词。"""
    logger.info("\n\n## generating video terms")
    video_terms = params.video_terms
    if not video_terms:
        # 开启“素材按文案顺序匹配”后，关键词也必须按叙事顺序生成，
        # 否则后续即使顺序下载/拼接，也只能复用一组全局主题词，
        # 无法改善“后面内容的画面提前出现”的问题。
        video_terms = llm.generate_terms(
            video_subject=params.video_subject,
            video_script=utils.remove_pause_tags(video_script),
            amount=8 if params.match_materials_to_script else 5,
            match_script_order=params.match_materials_to_script,
        )
    else:
        # 已是关键词列表 → 逐条去空白、去空项；纯分隔符输入不能进到付费重排/素材检索
        if isinstance(video_terms, str):
            video_terms = utils.split_comma_separated_terms(video_terms)
        elif isinstance(video_terms, list):
            video_terms = [term.strip() for term in video_terms]
            video_terms = [term for term in video_terms if term]
        else:
            raise ValueError("video_terms must be a string or a list of strings.")
        logger.debug(f"video terms: {utils.to_json(video_terms)}")

    if not video_terms:  # 关键词为空 → 标记失败
        _mark_task_failed(
            task_id,
            "terms",
            "failed to generate video search terms",
        )
        return None

    # 可选 TwelveLabs Marengo 语义重排：未启用返回原顺序，无副作用。
    # 顺序匹配模式下关键词顺序本身就是脚本叙事顺序，必须保持原样，故跳过。
    if not params.match_materials_to_script:
        video_terms = twelvelabs.rerank_terms_by_subject(
            video_subject=params.video_subject,
            search_terms=video_terms,
        )
    return video_terms


def save_script_data(task_id, video_script, video_terms, params):
    """把文案、关键词、参数写入任务产物文件 script.json。"""
    script_data = {
        "script": video_script,
        "search_terms": video_terms,
        "params": params,
    }
    task_artifacts.write_script_data(task_id, script_data)


def resolve_custom_audio_file(
    task_id: str,
    custom_audio_file: str | None,
    *,
    allow_server_file_input: bool = False,
) -> str:
    """解析并校验自定义音频文件路径（默认限制在任务目录内，防越权读取）。"""
    requested_file = (custom_audio_file or "").strip()
    if not requested_file:
        return ""  # 未提供 → 返回空串，后续走 TTS

    task_dir = utils.task_dir(task_id)
    try:
        # 先尝试解析成任务目录内的安全路径
        return file_security.resolve_path_within_directory(
            task_dir,
            requested_file,
        )
    except ValueError as exc:
        task_dir_error = exc  # 记录任务目录内解析失败原因

    # 任务目录内路径缺失时可以精确报错；越界路径无论是否存在都用通用错误，
    # 防止调用方探测服务器文件系统。
    if str(task_dir_error) == "file does not exist":
        raise task_dir_error

    # HTTP 请求等不可信调用方绝不能把提交路径变成服务端文件读取；
    # WebUI 上传本就落在任务目录；只有本机 CLI 显式允许解析别处文件。
    if not allow_server_file_input:
        raise ValueError(
            "custom audio file must be stored within the current task directory"
        ) from task_dir_error

    # 本机 CLI 场景：把相对路径解析到项目根目录下，绝对路径直接取真实路径
    server_audio_file = path.realpath(
        requested_file
        if path.isabs(requested_file)
        else path.join(utils.root_dir(), requested_file)
    )
    if not path.isabs(requested_file):
        project_root = path.realpath(utils.root_dir())
        try:
            # 相对路径必须仍位于项目根目录之内
            if path.commonpath([project_root, server_audio_file]) != project_root:
                raise ValueError(
                    "relative custom audio paths must stay within the project directory"
                )
        except ValueError as exc:
            raise ValueError(
                "custom audio file must be task-local or an existing server-side file"
            ) from exc
    if not path.isfile(server_audio_file):  # 不是存在的文件 → 报错
        raise ValueError(
            "custom audio file does not exist or is not a file"
        ) from task_dir_error
    return server_audio_file


def _resolve_reusable_voice_preview(
    task_id: str,
    params,
    video_script: str,
    voice_preview: dict | None,
) -> tuple[str, float, object] | None:
    """
    校验并解析 WebUI 提交的完整试听缓存。
    该载荷不是公开 API 参数，只能来自当前进程的 WebUI。即便如此，后台任务
    仍重新核对文案和全部配音参数，并限制音频位于当前任务目录；任何不一致都
    回退普通 TTS，不让过期试听污染正式成片。
    """
    if not voice_preview:  # 无试听缓存 → 返回 None
        return None
    # 期望一致的参数：文案、音色名、语速、音量
    expected_values = {
        "script": str(video_script or "").strip(),
        "voice_name": params.voice_name,
        "voice_rate": float(params.voice_rate),
        "voice_volume": float(params.voice_volume),
    }
    # 音量不为 1.0 或任一参数不一致 → 缓存已过期，跳过复用
    if not math.isclose(float(params.voice_volume), 1.0) or any(
        voice_preview.get(key) != value for key, value in expected_values.items()
    ):
        logger.info(
            f"skip stale voice preview cache, task_id: {task_id}, "
            "reason: voice parameters changed"
        )
        return None

    preview_file = path.realpath(str(voice_preview.get("audio_file") or ""))
    task_root = path.realpath(utils.task_dir(task_id))
    try:
        # 判断试听文件是否位于任务目录之内
        preview_is_task_local = path.commonpath([task_root, preview_file]) == task_root
    except ValueError:
        preview_is_task_local = False

    duration = voice_preview.get("duration")    # 试听音频时长
    sub_maker = voice_preview.get("sub_maker")  # 试听字幕时间轴对象
    # 文件越界、不是文件、时长非法、缺字幕对象 → 缓存无效，跳过
    if (
        not preview_is_task_local
        or not path.isfile(preview_file)
        or not isinstance(duration, (int, float))
        or not math.isfinite(duration)
        or duration <= 0
        or sub_maker is None
    ):
        logger.warning(
            f"skip invalid voice preview cache, task_id: {task_id}, "
            f"audio_file: {preview_file or '<empty>'}"
        )
        return None
    logger.info(
        f"using full voice preview audio, task_id: {task_id}, duration: {duration:.2f}s"
    )
    # 返回：音频路径、向上取整后的时长、字幕对象
    return preview_file, math.ceil(duration), sub_maker


def generate_audio(
    task_id,
    params,
    video_script,
    voice_preview=None,
    *,
    allow_server_file_input: bool = False,
    voxcpm_reference_audio: bytes | None = None,
    voxcpm_prompt_audio: bytes | None = None,
    voxcpm_prompt_text: str = "",
):
    """
    阶段 3：生成旁白音频。
    若提供自定义音频则直接使用（此时不返回字幕时间轴对象）；否则走 TTS。
    返回：(audio_file 音频路径, audio_duration 时长秒, sub_maker 字幕时间轴对象)
    """
    logger.info("\n\n## generating audio")
    # /audio 和 /subtitle 请求模型不含 custom_audio_file，这里做兼容读取，避免直调接口抛属性错误
    requested_custom_audio_file = getattr(params, "custom_audio_file", None)
    try:
        custom_audio_file = resolve_custom_audio_file(
            task_id,
            requested_custom_audio_file,
            allow_server_file_input=allow_server_file_input,
        )
    except ValueError as exc:
        _mark_task_failed(
            task_id,
            "audio",
            f"invalid custom audio file: {exc}",
        )
        return None, None, None

    if not custom_audio_file:
        # 无自定义音频 → 先尝试复用 WebUI 试听缓存
        reusable_preview = _resolve_reusable_voice_preview(
            task_id,
            params,
            video_script,
            voice_preview,
        )
        if reusable_preview:
            return reusable_preview
        logger.info("no custom audio file provided, using TTS to generate audio.")

        audio_file = path.join(utils.task_dir(task_id), "audio.mp3")
        # 组装 TTS 调用参数
        tts_kwargs = {
            "text": video_script,
            "voice_name": voice.parse_voice_name(params.voice_name),
            "voice_rate": params.voice_rate,
            "voice_file": audio_file,
        }
        # 条件携带 VoxCPM 参考音频/提示音频与提示文本
        if voxcpm_reference_audio is not None:
            tts_kwargs["voxcpm_reference_audio"] = voxcpm_reference_audio
        if voxcpm_prompt_audio is not None:
            tts_kwargs["voxcpm_prompt_audio"] = voxcpm_prompt_audio
            tts_kwargs["voxcpm_prompt_text"] = voxcpm_prompt_text

        sub_maker = voice.tts(**tts_kwargs)  # 调用 TTS 合成
        if sub_maker is None:  # 合成失败
            _mark_task_failed(
                task_id,
                "audio",
                "failed to synthesize audio; verify the selected voice and TTS connectivity",
            )
            return None, None, None

        # 以实际写出的音频文件测时长，而不是 sub_maker.cues[-1].end：
        # 后者是最后一个词的边界，TTS 在其后还留有固定尾音；
        # 时长低估会影响付费配乐调用、API/WebUI 时长上报和素材取材数量。
        file_duration = voice.get_audio_duration(audio_file)
        audio_duration = math.ceil(
            file_duration if file_duration > 0 else voice.get_audio_duration(sub_maker)
        )
        if audio_duration == 0:  # 时长为 0 → 失败
            _mark_task_failed(task_id, "audio", "generated audio duration is zero")
            return None, None, None
        return audio_file, audio_duration, sub_maker
    else:
        # 使用自定义音频文件：直接测时长，无字幕时间轴对象
        logger.info(f"using custom audio file: {custom_audio_file}")
        audio_duration = voice.get_audio_duration(custom_audio_file)
        if audio_duration == 0:
            _mark_task_failed(
                task_id,
                "audio",
                "custom audio duration is zero",
            )
            return None, None, None
        return custom_audio_file, audio_duration, None


def generate_subtitle(task_id, params, video_script, sub_maker, audio_file):
    """
    阶段 4：生成字幕文件。
    若关闭字幕或缺少字幕时间轴对象，返回空串；否则按配置提供方生成字幕。
    返回：subtitle_path 字幕文件路径。
    """
    logger.info("\n\n## generating subtitle")
    if not params.subtitle_enabled:  # 用户关闭字幕 → 直接返回空
        return ""

    final_subtitle_path = path.join(utils.task_dir(task_id), "subtitle.srt")
    # 读取字幕提供方配置（默认 edge）
    subtitle_provider = config.app.get("subtitle_provider", "edge").strip().lower()
    logger.info(f"\n\n## generating subtitle, provider: {subtitle_provider}")
    if not subtitle_provider:  # 提供方为空 → 跳过
        logger.info("subtitle provider is empty, skip subtitle generation")
        return ""

    if sub_maker is None and subtitle_provider != "whisper":
        # 自定义音频没走 TTS，因此没有 Edge/Azure 返回的时间轴；
        # 只有 Whisper 能直接从音频转写，其它提供方保持原行为，避免生成错误空时间轴。
        logger.warning(
            "subtitle maker is missing, skip subtitle generation for provider: "
            f"{subtitle_provider}"
        )
        return ""

    # 是否逐词显示字幕（word_by_word），默认整句
    is_word_level = getattr(params, "subtitle_display_mode", "sentence") == "word_by_word"

    # 失败重试绝不能复用上一条配音的字幕，使用临时文件上下文
    with staged_subtitle_file(final_subtitle_path) as subtitle_path:
        if subtitle_provider == "edge":
            # 用 TTS 时间轴生成 Edge 字幕
            voice.create_subtitle(
                text=video_script,
                sub_maker=sub_maker,
                subtitle_file=subtitle_path,
                word_level=is_word_level,
            )
            if not os.path.exists(subtitle_path):
                # Edge 偶尔因时间轴与文案不匹配而无产出；这里不自动切 Whisper，
                # 否则首次失败会在用户不知情下下载数 GB 模型。仅显式配置 Whisper 才加载模型，
                # Edge 失败则保留无字幕视频并记录原因，避免意外网络/磁盘开销。
                logger.warning(
                    "edge subtitle generation did not produce a subtitle file; "
                    "skip subtitles without falling back to whisper"
                )
                return ""

        if subtitle_provider == "whisper":
            # 从音频文件转写字幕
            subtitle.create(
                audio_file=audio_file,
                subtitle_file=subtitle_path,
                word_level=is_word_level,
            )
            if not subtitle.file_to_subtitles(subtitle_path):  # 无可用字幕条
                logger.warning("whisper produced no usable subtitle cues")
                return ""
            if not is_word_level:  # 整句模式：用原文校正字幕文本
                logger.info("\n\n## correcting subtitle")
                subtitle.correct(subtitle_file=subtitle_path, video_script=video_script)

        subtitle_lines = subtitle.file_to_subtitles(subtitle_path)
        if not subtitle_lines:  # 字幕文件无效
            logger.warning(f"subtitle file is invalid: {subtitle_path}")
            return ""

        os.replace(subtitle_path, final_subtitle_path)  # 临时文件转正为最终字幕
        return final_subtitle_path


def get_video_materials(
    task_id,
    params,
    video_terms,
    audio_duration,
    loomloom_video_request: loomloom.LoomLoomConfirmedVideoRequest | None = None,
    jalapeno_video_endpoint: volcengine_seedance.SeedanceEndpoint | None = None,
    codex_image_context: codex_image.CodexImageContext | None = None,
):
    """阶段 5：获取视频素材（本地预处理 / LoomLoom 云端生成 / 各来源下载）。"""
    if params.video_source == "local":
        # 来源为本地素材：预处理（裁剪时长、图片动效等）
        logger.info("\n\n## preprocess local materials")
        materials = video.preprocess_video(
            materials=params.video_materials,
            clip_duration=params.video_clip_duration,
            image_motion=params.image_motion,
        )
        if not materials:  # 无有效本地素材 → 失败
            _mark_task_failed(
                task_id,
                "materials",
                "no valid local video materials were found",
            )
            return None
        return [material_info.url for material_info in materials]

    elif params.video_source == "loomloom":
        # LoomLoom 云端视频生成：必须先有已确认报价请求
        if not isinstance(
            loomloom_video_request, loomloom.LoomLoomConfirmedVideoRequest
        ):
            _mark_task_failed(
                task_id,
                "materials",
                "LoomLoom video generation requires a confirmed quote",
            )
            return None
        request = loomloom_video_request
        logger.info(
            "\n\n## generating "
            f"{len(request.batch.input_rows)} video materials with LoomLoom"
        )
        run_id = ""
        try:
            request.validate()  # 校验请求完整性
            backend = loomloom.LoomLoomVideoBackend(request.settings)
            generation_progress.submitting("loomloom")
            execution = backend.execute(
                request.batch,
                client_request_id=request.client_request_id,
                listing_version_id=request.listing_version_id,
                confirm=True,
            )
            run_id = execution.run_id
            # execute 返回即表示付费任务已被远端接受；先把 run ID 写进进程日志，
            # 即使后续状态后端不可用，运维仍能凭日志在胜算云侧定位任务，
            # 不能让唯一标识只存在于局部变量。
            logger.info(
                "LoomLoom paid video run created: "
                f"task_id={task_id}, run_id={run_id}, "
                f"listing_version_id={request.listing_version_id}"
            )
            # 付费任务一旦创建就立即记录远端 ID；即使后续轮询超时，
            # 日志和任务状态仍能帮助找回产物。状态后端故障只能降低可观测性，
            # 不能中断已开始计费的远端任务和产物下载。
            _record_loomloom_run_reference(
                task_id=task_id,
                run_id=run_id,
                listing_version_id=request.listing_version_id,
            )
            backend.wait_for_run(run_id)  # 轮询等待生成完成
            return list(
                backend.download_video_results(
                    run_id,
                    utils.task_dir(task_id),
                )
            )
        except (loomloom.LoomLoomError, ValueError) as exc:
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details={
                    "loomloom_run_id": run_id,
                    "loomloom_listing_version_id": request.listing_version_id,
                },
            )
            return None
    else:
        # 其它来源：按关键词下载/生成素材
        logger.info(f"\n\n## downloading videos from {params.video_source}")
        generation_options = (
            {"jalapeno_video_endpoint": jalapeno_video_endpoint}
            if params.video_source == "jalapeno" and jalapeno_video_endpoint is not None
            else {}
        )
        if params.video_source == "codex_image":
            generation_options["codex_image_context"] = codex_image_context

        # 顺序匹配模式只在用户显式开启时生效；这里强制素材下载按关键词顺序轮询，
        # 避免某个早期关键词下载太多素材，把后续脚本主题挤出最终时间线。
        try:
            downloaded_videos = material.download_videos(
                task_id=task_id,
                search_terms=video_terms,
                source=params.video_source,
                video_aspect=params.video_aspect,
                video_concat_mode=(
                    VideoConcatMode.sequential
                    if params.match_materials_to_script
                    else params.video_concat_mode
                ),
                audio_duration=audio_duration * params.video_count,
                max_clip_duration=params.video_clip_duration,
                clip_speed=params.video_clip_speed,
                match_script_order=params.match_materials_to_script,
                image_motion=params.image_motion,
                # 素材阶段占 40%~50%：每下完一个文件推进一次，慢速网络下
                # 进度条不再长时间停在 40%。
                progress_callback=_stage_progress_reporter(task_id, 40, 50),
                **generation_options,
            )
        except aigei.AigeiError as exc:
            # 爱给网异常：保留错误码与请求 ID
            _mark_task_failed(
                task_id, "materials", str(exc),
                details={"error_key": exc.key, "error_params": {"request_id": exc.request_id}},
            )
            return None
        except volcengine_seedance.VolcEngineSeedanceError as exc:
            # 未确认状态、已生成但下载失败，都对应方舟控制台可恢复的远端任务；
            # 统一从异常携带的 task_id 写入失败状态。
            remote_task_id = str(getattr(exc, "task_id", "") or "").strip()
            details = (
                {("jalapeno_task_id" if params.video_source == "jalapeno"
                  else "volcengine_seedance_task_id"): remote_task_id}
                if remote_task_id
                else None
            )
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details=details,
            )
            return None
        except (
            material.WaveSpeedUnconfirmedTaskError,
            material.WaveSpeedDownloadError,
        ) as exc:
            # 付费预测已存在时，轮询/下载失败必须留下 prediction ID；
            # 已成功片段不能把这次不完整运行变成看似完成的视频任务。
            prediction_id = str(getattr(exc, "prediction_id", "") or "").strip()
            details = {"wavespeed_prediction_id": prediction_id} if prediction_id else None
            _mark_task_failed(task_id, "materials", str(exc), details=details)
            return None
        except material.OpenAIImagePaidResultError as exc:
            # 付费请求响应不确定、结果下载失败或本地渲染失败，都应停止再下单。
            details = (
                {"error_key": exc.key, "error_params": exc.params}
                if isinstance(exc, material.CodexImageMaterialError)
                else None
            )
            _mark_task_failed(task_id, "materials", str(exc), details=details)
            return None
        except ofox.OFoxError as exc:
            # OFox 与方舟同语义：保留可在控制台恢复的远端任务 ID。
            remote_task_id = str(getattr(exc, "task_id", "") or "").strip()
            details = (
                {"ofox_task_id": remote_task_id} if remote_task_id else None
            )
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details=details,
            )
            return None
        except metaso_minimax.MetasoMiniMaxError as exc:
            # 秘塔与方舟入口/字段名不同，不能合并成模糊 remote_task_id；
            # 保留明确供应商前缀便于定位平台。
            remote_task_id = str(getattr(exc, "task_id", "") or "").strip()
            details = (
                {"metaso_minimax_task_id": remote_task_id} if remote_task_id else None
            )
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details=details,
            )
            return None
        except infistar_video.InfistarVideoError as exc:
            remote_task_id = str(exc.task_id or "").strip()
            _mark_task_failed(
                task_id, "materials", str(exc),
                details={"infistar_task_id": remote_task_id} if remote_task_id else None,
            )
            return None
        except muapi.MuAPIError as exc:
            # MuAPI 任务被接受后即计费；响应不确定或完成后失败都保留远端请求 ID，
            # 便于用户在供应商后台查询。
            remote_task_id = str(getattr(exc, "task_id", "") or "").strip()
            details = {"muapi_task_id": remote_task_id} if remote_task_id else None
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details=details,
            )
            return None
        except useapi.UseAPIError as exc:
            # useapi.net 任务一旦开始就消耗用户自己的额度；
            # 未确认或完成后失败都保留 job ID，便于 GET /jobs 查询。
            remote_task_id = str(getattr(exc, "task_id", "") or "").strip()
            details = {"useapi_job_id": remote_task_id} if remote_task_id else None
            _mark_task_failed(
                task_id,
                "materials",
                str(exc),
                details=details,
            )
            return None

        if not downloaded_videos:  # 下载结果为空 → 失败
            _mark_task_failed(
                task_id,
                "materials",
                f"failed to download video materials from {params.video_source}",
            )
            return None
        return downloaded_videos


def _record_loomloom_run_reference(
    *, task_id: str, run_id: str, listing_version_id: str
) -> bool | None:
    """
    尽最大努力保存已创建的付费 LoomLoom Run，不让状态故障中断远端任务。
    返回 True 保存成功，False 任务记录已不存在，None 状态后端有限重试后仍不可用。
    调用方无论得到哪种结果都应继续轮询下载：execute 已产生外部付费副作用，
    停止本地流程只会让产物更难找回。
    """
    fields = {
        "loomloom_run_id": run_id,
        "loomloom_listing_version_id": listing_version_id,
    }
    for attempt in range(1, _LOOMLOOM_STATE_WRITE_ATTEMPTS + 1):
        try:
            updated = sm.state.patch_task(task_id, **fields)
        except Exception as exc:
            if attempt >= _LOOMLOOM_STATE_WRITE_ATTEMPTS:
                logger.exception(
                    "failed to persist LoomLoom paid run after retries: "
                    f"task_id={task_id}, run_id={run_id}, attempts={attempt}, "
                    f"error={exc}"
                )
                return None
            logger.warning(
                "retry LoomLoom paid run state update: "
                f"task_id={task_id}, run_id={run_id}, attempt={attempt}, "
                f"error={exc}"
            )
            time.sleep(_LOOMLOOM_STATE_RETRY_DELAY_SECONDS)
            continue
        if updated is False:
            logger.warning(
                "could not persist LoomLoom paid run because task is missing: "
                f"task_id={task_id}, run_id={run_id}"
            )
        return updated
    return None


def _get_material_source_groups(task_id: str, video_paths: list[str]) -> dict[str, str]:
    """从下载素材清单（script.json）反查每个片段对应的搜索关键词。"""
    try:
        with open(path.join(utils.task_dir(task_id), "script.json"), encoding="utf-8") as file:
            payload = json.load(file)
        # 本地文件名 → 搜索关键词 映射
        groups = {
            record["local_file"]: record["search_term"]
            for record in payload.get("material_sources", [])
            if isinstance(record, dict)
            and isinstance(record.get("local_file"), str)
            and isinstance(record.get("search_term"), str)
            and record["search_term"]
        }
        # 按当前视频路径的文件名反查关键词
        return {
            file: groups[path.basename(file)]
            for file in video_paths
            if path.basename(file) in groups
        }
    except (OSError, ValueError, AttributeError, TypeError) as exc:
        logger.warning(f"Cannot read material keyword groups: task_id={task_id}, error={exc}")
        return {}


def generate_final_videos(
    task_id, params, downloaded_videos, audio_file, subtitle_path, audio_duration,
    *, partial_results: dict | None = None,
):
    """
    阶段 6：合成最终成片。
    即使后续片段抛异常，也先记录已完成的产物。
    返回：(最终视频路径列表, 拼接中间视频路径列表, 告警列表)
    """
    final_video_paths = []      # final-N.mp4 路径列表
    combined_video_paths = []   # combined-N.mp4（拼接中间产物）路径列表
    warnings = []               # 过程告警
    if partial_results is not None:
        # 由调用方持有快照，以便状态后端在进度/检查点写入失败时仍能上报已完成文件
        partial_results.update(
            videos=final_video_paths, combined_videos=combined_video_paths,
            warnings=warnings,
        )

    # 多条视频且来源为可批量分配的公共素材源时，做批量素材分配
    allocate_batch_materials = params.video_count > 1 and params.video_source in {
        "pexels", "pixabay", "coverr", "aigei", "local"
    }
    source_usage = {}           # 素材文件已被复用次数
    material_selections = []    # 每条视频的素材选用记录
    # 顺序匹配 + 批量分配 + 非本地来源时，从清单恢复关键词分组
    source_groups = (
        _get_material_source_groups(task_id, downloaded_videos)
        if (allocate_batch_materials and params.match_materials_to_script
            and params.video_source != "local")
        else {}
    )

    video_music_provider = _VIDEO_MUSIC_PROVIDERS.get(params.bgm_type)
    # 配乐请求条件：有对应供应商，且配乐未被 0 音量禁用
    video_music_requested = (
        video_music_provider is not None
        and bgm_service.should_use_bgm(params.bgm_type, params.bgm_volume)
    )

    # 拼接模式选择：顺序匹配强制 sequential；单条用用户配置；多条随机分配
    if params.match_materials_to_script:
        video_concat_mode = VideoConcatMode.sequential
    elif params.video_count == 1:
        video_concat_mode = params.video_concat_mode
    else:
        video_concat_mode = VideoConcatMode.random
    video_transition_mode = params.video_transition_mode

    _progress = 50  # 合成阶段从 50% 进度起步
    for i in range(params.video_count):
        index = i + 1
        if partial_results is not None:
            partial_results["failed_video_index"] = index

        combined_video_path = path.join(
            utils.task_dir(task_id), f"combined-{index}.mp4"
        )
        logger.info(f"\n\n## combining video: {index} => {combined_video_path}")
        used_video_paths = []  # 本条视频实际选用的素材

        # 批量分配所需的上下文参数
        batch_options = (
            {
                "source_usage": source_usage,
                "source_groups": source_groups,
                "used_video_paths": used_video_paths,
            }
            if allocate_batch_materials else {}
        )

        # 每条视频占 50% 进度中的一份，合成与最终编码各占一半；
        # 片段处理是合成里最耗时的部分，逐段推进这一半进度。
        combine_share = 50 / params.video_count / 2
        video.combine_videos(
            combined_video_path=combined_video_path,
            video_paths=downloaded_videos,
            audio_file=audio_file,
            video_aspect=params.video_aspect,
            video_fit_mode=params.video_fit_mode,
            video_concat_mode=video_concat_mode,
            video_transition_mode=video_transition_mode,
            max_clip_duration=params.video_clip_duration,
            threads=params.n_threads,
            clip_speed=params.video_clip_speed,
            progress_callback=_stage_progress_reporter(
                task_id, _progress, _progress + combine_share
            ),
            **batch_options,
        )

        if allocate_batch_materials:
            # 统计本条选用素材、复用上一条的素材，并落盘选用记录
            selected_sources = list(dict.fromkeys(used_video_paths))
            reused_sources = [file for file in selected_sources if source_usage.get(file, 0)]
            for file in selected_sources:
                source_usage[file] = source_usage.get(file, 0) + 1
            material_selections.append({
                "video_index": index,
                "local_files": [path.basename(file) for file in used_video_paths],
                "reused_files": [path.basename(file) for file in reused_sources],
            })
            task_artifacts.patch_script_data(task_id, material_selections=material_selections)
            logger.info(
                f"Batch material allocation: video_index={index}, "
                f"sources={len(selected_sources)}, reused_sources={len(reused_sources)}"
            )
            if reused_sources:  # 有素材复用 → 记告警
                warnings.append({
                    "code": "batch_materials_reused",
                    "video_index": index,
                    "count": len(reused_sources),
                })

        _progress += 50 / params.video_count / 2
        sm.state.update_task(task_id, progress=_progress)

        final_video_path = path.join(utils.task_dir(task_id), f"final-{index}.mp4")
        # 视频配乐模式先明确禁用默认 BGM 解析，避免旧任务残留 bgm_file 被误用；
        # 只有音量大于 0 才生成代理并调用付费 API，0 音量统一跳过。
        bgm_file_override = "" if video_music_provider else None
        if video_music_requested:
            service = video_music_provider["service"]
            display_name = video_music_provider["display_name"]
            warning_code = video_music_provider["warning_code"]
            generated_bgm_path = path.join(
                utils.task_dir(task_id),
                (f"{params.bgm_type}-bgm-{index}{video_music_provider['suffix']}"),
            )
            try:
                service.generate_bgm(
                    video_path=combined_video_path,
                    output_path=generated_bgm_path,
                    video_duration=audio_duration,
                    prompt=_get_video_music_prompt(params),
                )
                bgm_file_override = generated_bgm_path
            except video_music_provider["error_type"] as exc:
                # 视频、旁白、字幕都已生成时，第三方配乐临时失败不应浪费整条任务；
                # 当前视频明确禁用 BGM，并把降级结果返回 WebUI 提醒用户。
                logger.warning(
                    f"{display_name} BGM generation failed: task_id={task_id}, "
                    f"video_index={index}, error={exc}"
                )
                bgm_file_override = ""
                warnings.append({"code": warning_code, "video_index": index})

        logger.info(f"\n\n## generating video: {index} => {final_video_path}")
        # 最终编码：烧字幕、混旁白与 BGM
        bgm_mix_succeeded = video.generate_video(
            video_path=combined_video_path,
            audio_path=audio_file,
            subtitle_path=subtitle_path,
            output_file=final_video_path,
            params=params,
            bgm_file_override=bgm_file_override,
        )
        if (
            video_music_provider is not None
            and bgm_file_override
            and not bgm_mix_succeeded
        ):
            # 第三方配乐已成功返回并通过 FFmpeg 校验，但 MoviePy 最终混音仍可能
            # 因运行环境失败；视频服务保留无 BGM 成片。API 生成失败时 override 为空，
            # 因此不会重复追加告警。
            warnings.append(
                {
                    "code": video_music_provider["warning_code"],
                    "video_index": index,
                }
            )

        final_video_paths.append(final_video_path)
        combined_video_paths.append(combined_video_path)
        _progress += 50 / params.video_count / 2
        # 推进进度并把已完成成片/中间产物/告警写回状态
        sm.state.update_task(
            task_id, progress=_progress, videos=list(final_video_paths),
            combined_videos=list(combined_video_paths), warnings=list(warnings) or None,
        )
    return final_video_paths, combined_video_paths, warnings


def _patch_cross_post_state(task_id: str, **kwargs) -> bool | None:
    """安全更新发布字段；短暂状态后端故障时有限重试。"""
    for attempt in range(1, _CROSS_POST_STATE_WRITE_ATTEMPTS + 1):
        try:
            return sm.state.patch_task(task_id, **kwargs)
        except Exception as exc:
            # Redis 短暂断连不应让任务永久停在 pending/processing；发布状态
            # 写入频率很低，用固定次数和短等待覆盖瞬时故障，避免后台线程无限阻塞。
            # 最后一次失败保留完整堆栈便于定位。
            if attempt >= _CROSS_POST_STATE_WRITE_ATTEMPTS:
                logger.exception(
                    f"failed to update cross-post state after retries, "
                    f"task_id: {task_id}, fields: {', '.join(kwargs)}, "
                    f"attempts: {attempt}, error: {exc}"
                )
                return None
            logger.warning(
                f"retry cross-post state update, task_id: {task_id}, "
                f"fields: {', '.join(kwargs)}, attempt: {attempt}, error: {exc}"
            )
            time.sleep(_CROSS_POST_STATE_RETRY_DELAY_SECONDS)
    return None


def _record_cross_post_failure(
    task_id: str,
    error: Exception,
    results: list[dict] | None = None,
) -> None:
    """尽最大努力保存发布失败；状态后端不可用时由日志保留诊断信息。"""
    updated = _patch_cross_post_state(
        task_id,
        cross_post_state=const.CROSS_POST_STATE_FAILED,
        cross_post_results=results or None,
        cross_post_error=str(error),
        cross_post_owner=None,
    )
    if updated is False:
        logger.warning(f"discard cross-post failure for missing task: {task_id}")


def _ensure_cross_post_terminal_state(task_id: str) -> None:
    """Future 结束后把仍处于活动态的任务收敛为失败。"""
    try:
        task = sm.state.get_task(task_id)
    except Exception as exc:
        # 此处已是 Future 的最终回调，没有后续同步调用方能处理异常；
        # 状态后端恢复后，下次进程启动仍会通过恢复逻辑处理遗留状态。
        logger.exception(
            f"failed to verify final cross-post state, task_id: {task_id}, error: {exc}"
        )
        return
    if not task or task.get("cross_post_state") not in _ACTIVE_CROSS_POST_STATES:
        return  # 空任务或已是终态 → 无需处理
    logger.warning(
        f"cross-post worker ended without terminal state, task_id: {task_id}, "
        f"state: {task.get('cross_post_state')}"
    )
    _record_cross_post_failure(
        task_id,
        RuntimeError("cross-post worker ended without persisting a terminal state"),
        task.get("cross_post_results"),
    )


def recover_interrupted_cross_posts(page_size: int = 100) -> int | None:
    """
    将进程重启后无法恢复的发布任务标记为失败。
    跨平台发布用当前进程内线程池，不是持久化任务队列。进程启动时，Redis 中
    残留的 pending/processing 不会自动继续；若仍视为运行中，用户将永久无法删除。
    这里只收集一次任务 ID，再读取当前状态；不能跨多次 Redis SCAN 按页码推进，
    否则扫描顺序变化会漏掉遗留任务。只处理当前进程无 Future、owner 也已不在的活动记录，
    并保留已生成的视频结果。
    """
    recovered = 0
    try:
        task_ids = sm.state.list_task_ids(scan_count=page_size)
        for task_id in task_ids:
            # 扫描后任务可能已删除或转终态；以最新状态决定是否恢复，
            # 不能用扫描时的旧快照覆盖已完成的发布结果。
            task = sm.state.get_task(task_id)
            if (
                not task
                or task.get("cross_post_state") not in _ACTIVE_CROSS_POST_STATES
                or _is_cross_post_active_in_process(task_id)
                or _is_cross_post_owner_alive(task.get("cross_post_owner"))
            ):
                continue
            updated = _patch_cross_post_state(
                task_id,
                cross_post_state=const.CROSS_POST_STATE_FAILED,
                cross_post_error=_INTERRUPTED_CROSS_POST_ERROR,
                cross_post_owner=None,
            )
            if updated is True:
                recovered += 1
    except Exception as exc:
        logger.exception(f"failed to recover interrupted cross-post tasks: {exc}")
        return None
    if recovered:
        logger.warning(f"recovered interrupted cross-post tasks: {recovered}")
    return recovered


def _run_cross_post(
    task_id: str,
    video_paths: tuple[str, ...],
    video_subject: str,
    video_script: str,
    video_language: str,
    platforms: tuple[str, ...],
    youtube_privacy_status: str,
    youtube_made_for_kids: bool = False,
    upload_account: dict | None = None,
) -> None:
    """后台执行跨平台发布，并只补充发布相关的任务字段。"""
    results = []  # 各平台/各视频上传结果
    try:
        # 先把发布状态置为处理中，并写入当前进程 owner
        state_updated = _patch_cross_post_state(
            task_id,
            cross_post_state=const.CROSS_POST_STATE_PROCESSING,
            cross_post_error=None,
            cross_post_owner=_cross_post_process_owner,
        )
        if state_updated is not True:
            # False 表示任务已删除，None 表示状态后端暂时不可用；两种都不应继续
            # 调用第三方接口，否则用户无法查询或控制这次发布。
            if state_updated is False:
                logger.warning(f"skip cross-post for missing task: {task_id}")
            else:
                _record_cross_post_failure(
                    task_id,
                    RuntimeError("failed to persist cross-post processing state"),
                )
            return
        logger.info(
            f"cross-post started, task_id: {task_id}, platforms: {', '.join(platforms)}"
        )

        youtube_extra = None
        post_title = video_subject or "Check out this video! #shorts #viral"
        if platforms:
            has_youtube = any(platform.startswith("youtube") for platform in platforms)
            social_platform = "youtube_shorts"
            if not has_youtube:
                first = (platforms[0] or "").strip().lower()
                social_platform = _CROSS_POST_SOCIAL_PLATFORMS.get(first, first)
            # 调用 LLM 生成标题、文案、标签等社交元数据
            metadata = llm.generate_social_metadata(
                video_subject=video_subject,
                video_script=video_script,
                language=video_language or "",
                platform=social_platform,
            )
            if has_youtube:  # YouTube 需要额外字段：标题、简介、标签、隐私、儿童声明等
                youtube_extra = {
                    "youtube_title": metadata.get("title", video_subject),
                    "youtube_description": metadata.get("caption", ""),
                    "tags": metadata.get("hashtags", []),
                    "privacyStatus": youtube_privacy_status,
                    "selfDeclaredMadeForKids": youtube_made_for_kids,
                    "containsSyntheticMedia": True,
                }
            post_title = (
                metadata.get("caption")
                or metadata.get("title")
                or video_subject
                or "Check out this video! #shorts #viral"
            )

        for video_path in video_paths:
            pending_result_index = None

            def record_background_request(request_id: str) -> None:
                nonlocal pending_result_index
                # 轮询前先持久化远端句柄；若进程在上传中途退出，
                # 恢复时仍能向用户暴露该 ID。
                pending_result_index = len(results)
                results.append(
                    {
                        "video_index": pending_result_index + 1,
                        "request_id": request_id,
                        "status": "processing",
                    }
                )
                if _patch_cross_post_state(
                    task_id, cross_post_results=list(results)
                ) is not True:
                    logger.warning(
                        "could not persist background upload request ID: "
                        f"task_id={task_id}, request_id={request_id}"
                    )

            upload_kwargs = {}
            if upload_account is not None:
                upload_kwargs["account"] = upload_account
            # 执行跨平台上传
            result = upload_post.cross_post_video(
                video_path=video_path,
                title=post_title,
                platforms=list(platforms),
                youtube_extra=youtube_extra,
                on_background_start=record_background_request,
                **upload_kwargs,
            )
            if not isinstance(result, dict):  # 响应非法 → 包装成失败结果
                result = {
                    "success": False,
                    "error": "Upload-Post returned an invalid response",
                }
            if pending_result_index is None:
                results.append(result)
            else:
                results[pending_result_index] = result

        # 汇总失败项
        failures = [result for result in results if not result.get("success")]
        if failures:
            error_messages = [
                str(
                    result.get("error")
                    or result.get("message")
                    or "unknown upload error"
                )
                for result in failures
            ]
            cross_post_state = const.CROSS_POST_STATE_FAILED
            cross_post_error = "; ".join(error_messages)
            logger.warning(
                f"cross-post completed with failures, task_id: {task_id}, "
                f"failed: {len(failures)}, total: {len(results)}"
            )
        else:
            cross_post_state = const.CROSS_POST_STATE_COMPLETE
            cross_post_error = None
            logger.success(
                f"cross-post completed, task_id: {task_id}, videos: {len(results)}"
            )
        # 写入最终发布状态与结果
        state_updated = _patch_cross_post_state(
            task_id,
            cross_post_state=cross_post_state,
            cross_post_results=results,
            cross_post_error=cross_post_error,
            cross_post_owner=None,
        )
        if state_updated is False:
            logger.warning(f"discard cross-post result for missing task: {task_id}")
        elif state_updated is None:
            # 上传已结束但结果未持久化时，不能继续保留 processing；
            # 失败状态写入会再走有限重试，至少给调用方明确终态。
            _record_cross_post_failure(
                task_id,
                RuntimeError("failed to persist final cross-post result"),
                results,
            )
    except Exception as exc:
        # 发布失败只影响发布状态，不能反向覆盖已完成的视频任务；
        # 异常原文写入任务状态，API 调用方无需访问服务端日志即可定位。
        logger.exception(f"cross-post failed, task_id: {task_id}, error: {exc}")
        _record_cross_post_failure(task_id, exc, results)


def _run_cross_post_with_slot(*args) -> None:
    """执行发布任务，并确保成功、失败或异常时都会归还队列容量。"""
    try:
        _run_cross_post(*args)
    except Exception as exc:
        # _run_cross_post 已处理预期异常；这里是最后一道保护，
        # 避免未来新增逻辑抛出的异常只保存在无人读取的 Future 中。
        task_id = str(args[0]) if args else "unknown"
        logger.exception(f"cross-post worker crashed, task_id: {task_id}, error: {exc}")
        if args:
            _record_cross_post_failure(task_id, exc)
    finally:
        _cross_post_slots.release()  # 无论成败都释放信号量


def _finalize_cross_post_future(task_id: str, future: Future) -> None:
    """清理 Future 注册，并确保取消、异常和状态写入失败都能收敛。"""
    _unregister_cross_post_future(task_id, future)
    try:
        error = future.exception()
    except CancelledError:
        # Future 在开始执行前被取消时，worker 的 finally 不会运行，
        # 因此在回调中归还信号量，并把持久化状态改为失败。
        logger.warning(f"cross-post future was cancelled, task_id: {task_id}")
        _cross_post_slots.release()
        _record_cross_post_failure(
            task_id,
            RuntimeError("cross-post job was cancelled before execution"),
        )
        return
    except Exception as exc:
        logger.exception(
            f"failed to inspect cross-post future, task_id: {task_id}, error: {exc}"
        )
        _ensure_cross_post_terminal_state(task_id)
        return
    if error is not None:
        logger.error(
            f"cross-post future failed, task_id: {task_id}, "
            f"error: {type(error).__name__}: {error}"
        )
    _ensure_cross_post_terminal_state(task_id)


def _schedule_cross_post(
    task_id: str,
    video_paths: list[str],
    params: VideoParams,
    video_script: str,
    platforms: list[str],
    youtube_privacy_status: str,
    youtube_made_for_kids: bool = False,
) -> str | None:
    """提交后台发布任务；成功返回 None，调度失败返回可查询的错误原因。"""
    if not _cross_post_slots.acquire(blocking=False):  # 非阻塞抢占信号量
        error = "cross-post queue is full; publishing was skipped"
        logger.warning(
            f"skip cross-post because queue is full, task_id: {task_id}, "
            f"capacity: {_cross_post_max_pending_tasks}"
        )
        _patch_cross_post_state(
            task_id,
            cross_post_state=const.CROSS_POST_STATE_FAILED,
            cross_post_error=error,
            cross_post_owner=None,
        )
        return error
    try:
        future = _cross_post_executor.submit(
            _run_cross_post_with_slot,
            task_id,
            tuple(video_paths),
            params.video_subject or "",
            video_script,
            params.video_language or "",
            tuple(platforms),
            youtube_privacy_status,
            youtube_made_for_kids,
            upload_post.upload_post_service.snapshot_account(),
        )
        _register_cross_post_future(task_id, future)
        # 给 Future 挂完成回调，绑定 task_id
        future.add_done_callback(partial(_finalize_cross_post_future, task_id))
    except RuntimeError as exc:
        # 线程池已关闭等运行时错误：回滚注册表、归还信号量、记失败
        _unregister_cross_post_future(task_id)
        _cross_post_slots.release()
        logger.exception(
            f"failed to schedule cross-post, task_id: {task_id}, error: {exc}"
        )
        _patch_cross_post_state(
            task_id,
            cross_post_state=const.CROSS_POST_STATE_FAILED,
            cross_post_error=f"failed to schedule cross-post: {exc}",
            cross_post_owner=None,
        )
        return f"failed to schedule cross-post: {exc}"
    return None


def _run_pipeline(
    task_id,
    params: VideoParams,
    stop_at: str = "video",
    voice_preview: dict | None = None,
    loomloom_video_request: loomloom.LoomLoomConfirmedVideoRequest | None = None,
    allow_server_file_input: bool = False,
    voxcpm_reference_audio: bytes | None = None,
    voxcpm_prompt_audio: bytes | None = None,
    voxcpm_prompt_text: str = "",
    jalapeno_video_endpoint: volcengine_seedance.SeedanceEndpoint | None = None,
    codex_image_context: codex_image.CodexImageContext | None = None,
):
    """流水线主体：按阶段推进视频生成，stop_at 控制跑到哪一步停下。"""
    logger.info(f"start task: {task_id}, stop_at: {stop_at}")
    # 初始化任务状态：处理中、进度 5%，清空历史失败信息与产物
    sm.state.update_task(
        task_id, state=const.TASK_STATE_PROCESSING, progress=5,
        failed_stage=None, error=None, error_key=None, error_params=None,
        videos=[], combined_videos=[], warnings=None, failed_video_index=None,
        generation_started_at=time.time(),
    )
    generation_progress.stage("preparing")

    # 完整成片且开启字幕时，先校验字幕颜色配置
    if stop_at == "video" and params.subtitle_enabled:
        try:
            video.validate_subtitle_colors(params)
        except ValueError as exc:
            return _mark_task_failed(task_id, "preflight", str(exc))

    # 素材/成片阶段：校验素材来源是否在白名单内
    if stop_at in {"materials", "video"} and params.video_source not in _SUPPORTED_VIDEO_SOURCES:
        return _mark_task_failed(
            task_id, "preflight", f"unsupported video source: {params.video_source!r}"
        )
    # 爱给网：必须配置 API Key
    if stop_at in {"materials", "video"} and params.video_source == "aigei" and not aigei.api_key():
        error = aigei.AigeiError("key_required")
        return _mark_task_failed(
            task_id, "preflight", str(error), details={"error_key": error.key}
        )
    # 火山方舟 Seedance：必须配置 Ark API Key
    if (
        stop_at in {"materials", "video"}
        and params.video_source == "volcengine_seedance"
        and not volcengine_seedance.is_enabled()
    ):
        return _mark_task_failed(
            task_id,
            "preflight",
            "Volcano Engine Seedance requires an Ark API key",
        )
    # Codex 图片：校验当前 OAuth 上下文是否有效
    if stop_at in {"materials", "video"} and params.video_source == "codex_image":
        try:
            if codex_image_context is None:
                codex_image_context = codex_image.capture_context()
            codex_image.assert_current(codex_image_context)
        except codex_oauth.CodexError as exc:
            return _mark_task_failed(
                task_id,
                "preflight",
                str(exc),
                details={"error_key": exc.key, "error_params": exc.params},
            )
    # Jalapeno：预检时冻结一次端点配置，避免后续素材提交读到被改写的 Key/模型/规格
    if stop_at in {"materials", "video"} and params.video_source == "jalapeno":
        try:
            if jalapeno_video_endpoint is None:
                jalapeno_video_endpoint = jalapeno_video.endpoint()
        except jalapeno_video.JalapenoVideoError as exc:
            return _mark_task_failed(task_id, "preflight", str(exc))
    # Infistar：校验 Key、模型 ID、画幅比例
    if stop_at in {"materials", "video"} and params.video_source == "infistar":
        try:
            if not infistar_video.is_enabled():
                raise infistar_video.InfistarVideoError("Infistar video generation requires an API key")
            infistar_video.model_id()
            if params.video_aspect not in {"16:9", "9:16"}:
                raise infistar_video.InfistarVideoError("Infistar video currently supports 16:9 and 9:16")
        except infistar_video.InfistarVideoError as exc:
            return _mark_task_failed(task_id, "preflight", str(exc))
    # OFox：必须配置 API Key
    if (
        stop_at in {"materials", "video"}
        and params.video_source == "ofox"
        and not ofox.is_enabled()
    ):
        return _mark_task_failed(
            task_id,
            "preflight",
            "OFox video generation requires an OFox API key",
        )
    # 秘塔 MiniMax：必须配置 API Key
    if (
        stop_at in {"materials", "video"}
        and params.video_source == "metaso_minimax"
        and not metaso_minimax.is_enabled()
    ):
        return _mark_task_failed(
            task_id,
            "preflight",
            "Metaso MiniMax requires an API key",
        )
    # MuAPI：必须配置 API Key
    if (
        stop_at in {"materials", "video"}
        and params.video_source == "muapi"
        and not muapi.is_enabled()
    ):
        return _mark_task_failed(
            task_id,
            "preflight",
            "MuAPI video generation requires a MuAPI API key",
        )
    # useapi 视频：先检查 token、模型、画幅，避免文案/配音/字幕白跑
    if stop_at in {"materials", "video"} and params.video_source == "useapi":
        try:
            if not useapi.is_enabled():
                raise useapi.UseAPIError(
                    "useapi.net video generation requires a useapi.net API token"
                )
            useapi.check_aspect(useapi.model_id(), params.video_aspect)
        except useapi.UseAPIError as exc:
            return _mark_task_failed(task_id, "preflight", str(exc))
    # useapi 图片：检查 token 与图片模型
    if stop_at in {"materials", "video"} and params.video_source == "useapi_image":
        try:
            if not useapi.is_enabled():
                raise useapi.UseAPIError(
                    "useapi.net image generation requires a useapi.net API token"
                )
            useapi.image_model_id()
        except useapi.UseAPIError as exc:
            return _mark_task_failed(task_id, "preflight", str(exc))
    # OpenAI 图片：检查基础地址、模型等配置
    if (
        stop_at in {"materials", "video"}
        and params.video_source == "openai_image"
        and not material.is_openai_image_enabled(
            config.snapshot_config_with_pending(config.app)
        )
    ):
        return _mark_task_failed(
            task_id,
            "preflight",
            "OpenAI image source requires openai_image_base_url and "
            "openai_image_model in config.toml (openai_image_api_keys is "
            "optional for local gateways that need no auth)",
        )

    # 只有完整成片流程需要视频配乐供应商；尽早阻止缺 Key 的完整任务，
    # 避免先消耗 LLM、TTS 和素材额度；中间产物接口仍可独立使用。
    video_music_provider = _VIDEO_MUSIC_PROVIDERS.get(params.bgm_type)
    video_music_enabled = (
        stop_at == "video"
        and video_music_provider is not None
        and bgm_service.should_use_bgm(params.bgm_type, params.bgm_volume)
    )
    if video_music_enabled:
        service = video_music_provider["service"]
        display_name = video_music_provider["display_name"]
        if not service.is_enabled():
            return _mark_task_failed(
                task_id,
                "preflight",
                f"{display_name} background music requires an API key",
            )
        # WebUI 会限制输入长度，但 API、CLI 和历史任务可绕过前端控件；
        # 在生成脚本、配音、素材之前按供应商上限再次校验，避免成片后才被第三方拒绝。
        music_prompt = _get_video_music_prompt(params)
        max_prompt_length = int(getattr(service, "MAX_PROMPT_LENGTH", 0) or 0)
        if max_prompt_length and len(music_prompt) > max_prompt_length:
            return _mark_task_failed(
                task_id,
                "preflight",
                (f"{display_name} music prompt exceeds {max_prompt_length} characters"),
            )
        # 供应商可选提供不计费的账号前置检查；检查函数只抛确定性错误，
        # 网络波动或权限范围无法确认时由服务层记警告并继续实际生成。
        validate_access = getattr(service, "validate_generation_access", None)
        if callable(validate_access):
            try:
                validate_access()
            except video_music_provider["error_type"] as exc:
                return _mark_task_failed(task_id, "preflight", str(exc))

    # 只有 script/terms 中间产物不需要 FFmpeg；API、CLI、WebUI 都走这个共享入口，
    # 因此在此统一探测，保证三条路径行为一致。放在配乐 Key 校验之后，
    # 是为了不改变原有“最先失败”的顺序和错误信息。
    if stop_at not in ("script", "terms") and not utils.check_ffmpeg_ready():
        return _mark_task_failed(
            task_id,
            "preflight",
            "ffmpeg is not available; install ffmpeg or set app.ffmpeg_path "
            "in config.toml to a working ffmpeg executable",
        )

    # ---------- 1. 生成文案 ----------
    generation_progress.stage("script")
    use_storyboard = bool(params.use_storyboard) and not (
        params.video_script or ""
    ).strip()
    storyboard_data = None
    if use_storyboard:
        storyboard_data = generate_storyboard(task_id, params)
        if storyboard_data is None:
            return _mark_task_failed(
                task_id, "script", "failed to generate video storyboard"
            )
        video_script = storyboard.to_video_script(storyboard_data)
    else:
        video_script = generate_script(task_id, params)
    # LLM 适配器用前缀 "Error: " 作为失败哨兵；用户自填文案可能合法地以该前缀开头，
    # 因此只对 LLM 生成的文案做错误解读。
    is_provider_error = (
        not use_storyboard
        and not (params.video_script or "").strip()
        and isinstance(video_script, str)
        and video_script.startswith("Error: ")
    )
    if not video_script or is_provider_error:
        error = (
            video_script.removeprefix("Error: ").strip()
            if is_provider_error
            else "failed to generate video script"
        )
        return _mark_task_failed(task_id, "script", error)
    sm.state.update_task(task_id, state=const.TASK_STATE_PROCESSING, progress=10)

    if stop_at == "script":  # 只跑到文案 → 置完成并返回
        sm.state.update_task(
            task_id, state=const.TASK_STATE_COMPLETE, progress=100, script=video_script
        )
        return {"script": video_script}

    # ---------- 2. 生成关键词 ----------
    generation_progress.stage("terms")
    video_terms = ""
    if stop_at in {"terms", "materials", "video"} and params.video_source != "local":
        if storyboard_data is not None and not params.video_terms:
            # 分镜已经给出每镜检索词，按镜序直接投影，既不再次调用模型，也不打乱镜序。
            video_terms = storyboard.to_video_terms(storyboard_data)
        else:
            video_terms = generate_terms(task_id, params, video_script)
        if not video_terms:
            return _mark_task_failed(
                task_id,
                "terms",
                "failed to generate video search terms",
            )
    save_script_data(task_id, video_script, video_terms, params)

    if stop_at == "terms":  # 只跑到关键词 → 置完成并返回
        sm.state.update_task(
            task_id, state=const.TASK_STATE_COMPLETE, progress=100, terms=video_terms
        )
        return {"script": video_script, "terms": video_terms}
    sm.state.update_task(task_id, state=const.TASK_STATE_PROCESSING, progress=20)

    # ---------- 3. 生成旁白音频 ----------
    generation_progress.stage("audio")
    generate_audio_kwargs = {
        "voice_preview": voice_preview,
        "allow_server_file_input": allow_server_file_input,
    }
    if voxcpm_reference_audio is not None:
        generate_audio_kwargs["voxcpm_reference_audio"] = voxcpm_reference_audio
    if voxcpm_prompt_audio is not None:
        generate_audio_kwargs["voxcpm_prompt_audio"] = voxcpm_prompt_audio
        generate_audio_kwargs["voxcpm_prompt_text"] = voxcpm_prompt_text
    audio_file, audio_duration, sub_maker = generate_audio(
        task_id,
        params,
        video_script,
        **generate_audio_kwargs,
    )
    if not audio_file:
        return _mark_task_failed(
            task_id,
            "audio",
            "failed to prepare narration audio",
        )
    sm.state.update_task(task_id, state=const.TASK_STATE_PROCESSING, progress=30)

    if stop_at == "audio":  # 只跑到音频
        # 纯音频导出没有最终混音器，在这里对自有输出做增益处理（绝不改自定义输入）
        audio_volume = 1.0 if params.voice_volume is None else float(params.voice_volume)
        if audio_volume != 1.0:
            descriptor, output_file = tempfile.mkstemp(
                prefix="audio-export-", suffix=".mp3", dir=utils.task_dir(task_id)
            )
            os.close(descriptor)
            export_ready = False
            try:
                export_ready = voice.apply_audio_volume(audio_file, output_file, audio_volume)
                if not export_ready:
                    return _mark_task_failed(task_id, "audio", "failed to apply audio export volume")
            finally:
                if not export_ready:
                    try:
                        os.remove(output_file)
                    except OSError as exc:
                        logger.warning(f"failed to remove incomplete audio export: {exc}")
            audio_file = output_file
        sm.state.update_task(
            task_id,
            state=const.TASK_STATE_COMPLETE,
            progress=100,
            audio_file=audio_file,
        )
        return {"audio_file": audio_file, "audio_duration": audio_duration}

    # ---------- 4. 生成字幕 ----------
    generation_progress.stage("subtitle")
    subtitle_path = generate_subtitle(
        task_id, params, video_script, sub_maker, audio_file
    )
    if stop_at == "subtitle":  # 只跑到字幕
        if not subtitle_path:
            return _mark_task_failed(
                task_id,
                "subtitle",
                "failed to generate subtitles; verify the subtitle provider and timeline",
            )
        sm.state.update_task(
            task_id,
            state=const.TASK_STATE_COMPLETE,
            progress=100,
            subtitle_path=subtitle_path,
        )
        return {"subtitle_path": subtitle_path}
    sm.state.update_task(task_id, state=const.TASK_STATE_PROCESSING, progress=40)

    # ---------- 5. 获取素材 ----------
    generation_progress.stage("materials")
    downloaded_videos = get_video_materials(
        task_id,
        params,
        video_terms,
        audio_duration,
        loomloom_video_request=loomloom_video_request,
        **({"codex_image_context": codex_image_context}
           if codex_image_context is not None else {}),
        **({"jalapeno_video_endpoint": jalapeno_video_endpoint}
           if jalapeno_video_endpoint is not None else {}),
    )
    if not downloaded_videos:
        return _mark_task_failed(
            task_id,
            "materials",
            "failed to prepare video materials",
        )
    if stop_at == "materials":  # 只跑到素材
        sm.state.update_task(
            task_id,
            state=const.TASK_STATE_COMPLETE,
            progress=100,
            materials=downloaded_videos,
        )
        return {"materials": downloaded_videos}
    sm.state.update_task(task_id, state=const.TASK_STATE_PROCESSING, progress=50)

    # 仅完整成片流程才处理拼接模式；避免 /subtitle、/audio 这类请求访问不存在的字段
    if type(params.video_concat_mode) is str:
        params.video_concat_mode = VideoConcatMode(params.video_concat_mode)

    # ---------- 6. 合成最终成片 ----------
    generation_progress.stage("rendering")
    partial_results = {}
    try:
        final_video_paths, combined_video_paths, generation_warnings = generate_final_videos(
            task_id,
            params,
            downloaded_videos,
            audio_file,
            subtitle_path,
            audio_duration,
            partial_results=partial_results,
        )
    except Exception as exc:
        logger.exception(f"video batch failed, task_id: {task_id}, error: {exc}")
        # 失败片段的告警并不代表可用产物；只保留完成数以内的告警
        completed_count = len(partial_results.get("videos", []))
        partial_results["warnings"] = [
            warning for warning in partial_results.get("warnings", [])
            if warning.get("video_index", 0) <= completed_count
        ] or None
        return _mark_task_failed(
            task_id, "video", f"{type(exc).__name__}: {exc}", details=partial_results,
        )
    if not final_video_paths:
        return _mark_task_failed(
            task_id,
            "video",
            "failed to generate final video",
        )
    logger.success(
        f"task {task_id} finished, generated {len(final_video_paths)} videos."
    )

    # ---------- 7. 成片完成后按需跨平台发布 ----------
    # 第三方上传可能耗时数分钟，不应阻塞视频结果返回，也不能反向影响已生成的成片。
    cross_post_enabled = (
        upload_post.upload_post_service.is_configured()
        and upload_post.upload_post_service.auto_upload
    )
    platforms = (
        list(upload_post.upload_post_service.platforms) if cross_post_enabled else []
    )
    should_cross_post = cross_post_enabled and bool(platforms)
    if cross_post_enabled and not platforms:
        logger.warning(
            f"skip cross-post because no platforms are configured, task_id: {task_id}"
        )

    cross_post_state = const.CROSS_POST_STATE_PENDING if should_cross_post else None
    kwargs = {
        "videos": final_video_paths,
        "combined_videos": combined_video_paths,
        "script": video_script,
        "terms": video_terms,
        "audio_file": audio_file,
        "audio_duration": audio_duration,
        "subtitle_path": subtitle_path,
        "materials": downloaded_videos,
        "cross_post_state": cross_post_state,
        "cross_post_results": None,
        "cross_post_error": None,
        "cross_post_owner": _cross_post_process_owner if should_cross_post else None,
        "warnings": generation_warnings or None,
    }
    # 先把视频任务置为完成、进度 100%
    sm.state.update_task(
        task_id, state=const.TASK_STATE_COMPLETE, progress=100, **kwargs
    )

    if should_cross_post:
        scheduling_error = _schedule_cross_post(
            task_id=task_id,
            video_paths=final_video_paths,
            params=params,
            video_script=video_script,
            platforms=platforms,
            youtube_privacy_status=(
                upload_post.upload_post_service.youtube_privacy_status
            ),
            # 固定排队时的受众选择，之后修改 WebUI 不应改变已排队视频的声明
            youtube_made_for_kids=(
                upload_post.upload_post_service.youtube_made_for_kids
            ),
        )
        # 队列满或线程池关闭属于同步可知的调度失败；任务状态已由调度函数更新，
        # 这里同步修正返回快照，避免调用方收到与后续查询不一致的 pending。
        if scheduling_error:
            kwargs["cross_post_state"] = const.CROSS_POST_STATE_FAILED
            kwargs["cross_post_error"] = scheduling_error
            kwargs["cross_post_owner"] = None
    return kwargs


def start(
    task_id,
    params: VideoParams,
    stop_at: str = "video",
    voice_preview: dict | None = None,
    loomloom_video_request: loomloom.LoomLoomConfirmedVideoRequest | None = None,
    allow_server_file_input: bool = False,
    voxcpm_reference_audio: bytes | None = None,
    voxcpm_prompt_audio: bytes | None = None,
    voxcpm_prompt_text: str = "",
    jalapeno_video_endpoint: volcengine_seedance.SeedanceEndpoint | None = None,
    codex_image_context: codex_image.CodexImageContext | None = None,
):
    """
    执行任务流水线，并确保未预期异常也转换成可查询的失败状态。
    ``allow_server_file_input`` 只供本机 CLI 使用；HTTP API 和 WebUI 必须保持
    默认值，让自定义音频始终受当前任务目录约束。
    """
    with generation_progress.task_scope(task_id):
        try:
            return _run_pipeline(
                task_id,
                params,
                stop_at=stop_at,
                voice_preview=voice_preview,
                loomloom_video_request=loomloom_video_request,
                allow_server_file_input=allow_server_file_input,
                voxcpm_reference_audio=voxcpm_reference_audio,
                voxcpm_prompt_audio=voxcpm_prompt_audio,
                voxcpm_prompt_text=voxcpm_prompt_text,
                **({"codex_image_context": codex_image_context}
                   if codex_image_context is not None else {}),
                **({"jalapeno_video_endpoint": jalapeno_video_endpoint}
                   if jalapeno_video_endpoint is not None else {}),
            )
        except Exception as exc:
            logger.exception(
                f"unexpected task pipeline failure, task_id: {task_id}, error: {exc}"
            )
            return _mark_task_failed(
                task_id,
                "pipeline",
                f"{type(exc).__name__}: {exc}",
            )


if __name__ == "__main__":
    # 直接运行本文件时的自测入口：用一个示例参数跑完整成片流程
    task_id = "task_id"
    params = VideoParams(
        video_subject="金钱的作用",
        voice_name="zh-CN-XiaoyiNeural-Female",
        voice_rate=1.0,
    )
    start(task_id, params, stop_at="video")
