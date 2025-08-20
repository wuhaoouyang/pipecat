#
# Copyright (c) 2024–2025, Daily
#
# SPDX-License-Identifier: BSD 2-Clause License
#

import argparse
import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from typing import Any, Callable, Dict, Mapping, Optional

import aiohttp
import uvicorn
from dotenv import load_dotenv
from fastapi import BackgroundTasks, FastAPI, WebSocket
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from loguru import logger
from livekit import api

from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.transports.base_transport import BaseTransport, TransportParams
# from pipecat.transports.network.fastapi_websocket import (
#     FastAPIWebsocketParams,
#     FastAPIWebsocketTransport,
# )
# from pipecat.transports.network.small_webrtc import SmallWebRTCTransport
# from pipecat.transports.network.webrtc_connection import IceServer, SmallWebRTCConnection
# from pipecat.transports.services.daily import DailyParams, DailyTransport
from pipecat.transports.services.livekit import LiveKitParams, LiveKitTransport

# Load environment variables
load_dotenv(override=True)


# def get_transport_client_id(transport: BaseTransport, client: Any) -> str:
#     if isinstance(transport, SmallWebRTCTransport):
#         return client.pc_id
#     elif isinstance(transport, DailyTransport):
#         return client["id"]
#     logger.warning(f"Unable to get client id from unsupported transport {type(transport)}")
#     return ""


# async def maybe_capture_participant_camera(
#     transport: BaseTransport, client: Any, framerate: int = 0
# ):
#     if isinstance(transport, DailyTransport):
#         await transport.capture_participant_video(
#             client["id"], framerate=framerate, video_source="camera"
#         )


# async def maybe_capture_participant_screen(
#     transport: BaseTransport, client: Any, framerate: int = 0
# ):
#     if isinstance(transport, DailyTransport):
#         await transport.capture_participant_video(
#             client["id"], framerate=framerate, video_source="screenVideo"
#         )


# def run_example_daily(
#     run_example: Callable,
#     args: argparse.Namespace,
#     params: DailyParams,
# ):
#     logger.info("Running example with DailyTransport...")

#     from pipecat.examples.daily_runner import configure

#     async def run():
#         async with aiohttp.ClientSession() as session:
#             (room_url, token) = await configure(session)

#             # Run example function with DailyTransport transport arguments.
#             transport = DailyTransport(room_url, token, "Pipecat", params=params)
#             await run_example(transport, args, True)

#     asyncio.run(run())

def generate_token(room_name: str, participant_name: str, api_key: str, api_secret: str) -> str:
    token = api.AccessToken(api_key, api_secret)
    token.with_identity(participant_name).with_name(participant_name).with_grants(
        api.VideoGrants(
            room_join=True,
            room=room_name,
        )
    )

    return token.to_jwt()

async def configure_livekit():
    room_name = os.getenv("LIVEKIT_ROOM_NAME")
    url = os.getenv("LIVEKIT_URL")
    api_key = os.getenv("LIVEKIT_API_KEY")
    api_secret = os.getenv("LIVEKIT_API_SECRET")

    if not room_name:
        raise Exception(
            "No LiveKit room specified. Use the -r/--room option from the command line, or set LIVEKIT_ROOM_NAME in your environment."
        )

    if not url:
        raise Exception(
            "No LiveKit server URL specified. Use the -u/--url option from the command line, or set LIVEKIT_URL in your environment."
        )

    if not api_key or not api_secret:
        raise Exception(
            "LIVEKIT_API_KEY and LIVEKIT_API_SECRET must be set in environment variables."
        )

    token = generate_token(room_name, "Say One Thing", api_key, api_secret)

    user_token = generate_token(room_name, "User", api_key, api_secret)
    logger.info(f"User token: {user_token}")

    return (url, token, room_name)

def run_example_livekit(
    run_example: Callable,
    args: argparse.Namespace,
    params: LiveKitParams,
):
    logger.info("Running example with LiveKitTransport...")

    async def run():
        (room_url, token, room_name) = await configure_livekit()

        room_name = os.getenv("LIVEKIT_ROOM_NAME")
        # Run example function with Livekit transport arguments.
        transport = LiveKitTransport(
            url=room_url,
            token=token,
            room_name=room_name,
            params=params,
        )
        await run_example(transport, args, True)

    asyncio.run(run())


# def run_example_webrtc(
#     run_example: Callable,
#     args: argparse.Namespace,
#     params: TransportParams,
# ):
#     logger.info("Running example with SmallWebRTCTransport...")

#     from pipecat_ai_small_webrtc_prebuilt.frontend import SmallWebRTCPrebuiltUI

#     app = FastAPI()

#     # Store connections by pc_id
#     pcs_map: Dict[str, SmallWebRTCConnection] = {}

#     ice_servers = [
#         IceServer(
#             urls="stun:stun.l.google.com:19302",
#         )
#     ]

#     # Mount the frontend at /
#     app.mount("/client", SmallWebRTCPrebuiltUI)

#     @app.get("/", include_in_schema=False)
#     async def root_redirect():
#         return RedirectResponse(url="/client/")

#     @app.post("/api/offer")
#     async def offer(request: dict, background_tasks: BackgroundTasks):
#         pc_id = request.get("pc_id")

#         if pc_id and pc_id in pcs_map:
#             pipecat_connection = pcs_map[pc_id]
#             logger.info(f"Reusing existing connection for pc_id: {pc_id}")
#             await pipecat_connection.renegotiate(
#                 sdp=request["sdp"],
#                 type=request["type"],
#                 restart_pc=request.get("restart_pc", False),
#             )
#         else:
#             pipecat_connection = SmallWebRTCConnection(ice_servers)
#             await pipecat_connection.initialize(sdp=request["sdp"], type=request["type"])

#             @pipecat_connection.event_handler("closed")
#             async def handle_disconnected(webrtc_connection: SmallWebRTCConnection):
#                 logger.info(f"Discarding peer connection for pc_id: {webrtc_connection.pc_id}")
#                 pcs_map.pop(webrtc_connection.pc_id, None)

#             # Run example function with SmallWebRTC transport arguments.
#             transport = SmallWebRTCTransport(params=params, webrtc_connection=pipecat_connection)
#             background_tasks.add_task(run_example, transport, args, False)

#         answer = pipecat_connection.get_answer()
#         # Updating the peer connection inside the map
#         pcs_map[answer["pc_id"]] = pipecat_connection

#         return answer

#     @asynccontextmanager
#     async def lifespan(app: FastAPI):
#         yield  # Run app
#         coros = [pc.disconnect() for pc in pcs_map.values()]
#         await asyncio.gather(*coros)
#         pcs_map.clear()

#     uvicorn.run(app, host=args.host, port=args.port)


# def run_example_twilio(
#     run_example: Callable,
#     args: argparse.Namespace,
#     params: FastAPIWebsocketParams,
# ):
#     logger.info("Running example with FastAPIWebsocketTransport (Twilio)...")

#     app = FastAPI()

#     app.add_middleware(
#         CORSMiddleware,
#         allow_origins=["*"],  # Allow all origins for testing
#         allow_credentials=True,
#         allow_methods=["*"],
#         allow_headers=["*"],
#     )

#     @app.post("/")
#     async def start_call():
#         logger.debug("POST TwiML")

#         xml_content = f"""<?xml version="1.0" encoding="UTF-8"?>
# <Response>
#   <Connect>
#     <Stream url="wss://{args.proxy}/ws"></Stream>
#   </Connect>
#   <Pause length="40"/>
# </Response>
#         """
#         return HTMLResponse(content=xml_content, media_type="application/xml")

#     @app.websocket("/ws")
#     async def websocket_endpoint(websocket: WebSocket):
#         await websocket.accept()

#         logger.debug("WebSocket connection accepted")

#         # Reading Twilio data.
#         start_data = websocket.iter_text()
#         await start_data.__anext__()
#         call_data = json.loads(await start_data.__anext__())
#         print(call_data, flush=True)
#         stream_sid = call_data["start"]["streamSid"]
#         call_sid = call_data["start"]["callSid"]

#         # Create websocket transport and update params.
#         params.add_wav_header = False
#         params.serializer = TwilioFrameSerializer(
#             stream_sid=stream_sid,
#             call_sid=call_sid,
#             account_sid=os.getenv("TWILIO_ACCOUNT_SID", ""),
#             auth_token=os.getenv("TWILIO_AUTH_TOKEN", ""),
#         )
#         transport = FastAPIWebsocketTransport(websocket=websocket, params=params)
#         await run_example(transport, args, False)

#     uvicorn.run(app, host=args.host, port=args.port)


def run_main(
    run_example: Callable,
    args: argparse.Namespace,
    transport_params: Mapping[str, Callable] = {},
):
    if args.transport not in transport_params:
        logger.error(f"Transport '{args.transport}' not supported by this example")
        return

    params = transport_params[args.transport]()
    match args.transport:
        # case "daily":
        #     run_example_daily(run_example, args, params)
        # case "webrtc":
        #     run_example_webrtc(run_example, args, params)
        # case "twilio":
        #     run_example_twilio(run_example, args, params)
        case "livekit":
            run_example_livekit(run_example, args, params)


def main(
    run_example: Callable,
    *,
    parser: Optional[argparse.ArgumentParser] = None,
    transport_params: Mapping[str, Callable] = {},
):
    if not parser:
        parser = argparse.ArgumentParser(description="Pipecat Bot Runner")
    parser.add_argument(
        "--host", default="localhost", help="Host for HTTP server (default: localhost)"
    )
    parser.add_argument(
        "--port", type=int, default=7860, help="Port for HTTP server (default: 7860)"
    )
    parser.add_argument(
        "--transport",
        "-t",
        type=str,
        choices=["livekit", "daily", "webrtc", "twilio"],
        default="livekit",
        help="The transport this example should use",
    )
    parser.add_argument(
        "--proxy", "-x", help="A public proxy host name (no protocol, e.g. proxy.example.com)"
    )
    parser.add_argument("--verbose", "-v", action="count", default=0)
    args = parser.parse_args()

    # Log level
    logger.remove(0)
    logger.add(sys.stderr, level="TRACE" if args.verbose else "DEBUG")

    # Import the bot file
    run_main(run_example, args, transport_params)
