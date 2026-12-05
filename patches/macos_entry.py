#!/usr/bin/env python3
"""JSONL adapter for the macOS Doubao IME ASR protocol.

This is a local fallback for the Android adapter. Unlike the Android path it
does not register a device or fetch a token: the macOS gateway accepts a
16-digit device_id and uses plain 16 kHz mono PCM. The important difference is
that it sends FinishTask after FinishSession, which releases the server-side
task instead of leaving it to time out.

It speaks the same stdin/stdout JSONL protocol as the external Android adapter:
  in:  {"type":"audio","audio_base64":"..."} / {"type":"finish"} / {"type":"cancel"}
  out: session_started / partial / final / error / closed
"""
import base64
import importlib.util
import json
import os
import queue
import secrets
import socket
import sys
import threading
import time
import urllib.parse
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASE_PATH = ROOT / 'work/asr/vinput-registry/resources/providers/doubaoime/streaming/entry.py'
spec = importlib.util.spec_from_file_location('doubao_protocol_base', BASE_PATH)
base = importlib.util.module_from_spec(spec)
spec.loader.exec_module(base)

APP_KEY = 'OrnqKvSSrs'
AID = '685343'
HOST = 'frontier-audio-ime-ws.doubao.com'
CHUNK_BYTES = 3200
DEVICE_ID_PATH = ROOT / 'work/private/macos-device-id'


def write(event):
    base.write_stdout(event)


def device_id():
    try:
        value = DEVICE_ID_PATH.read_text().strip()
        if len(value) == 16 and value.isdigit():
            return value
    except OSError:
        pass
    value = '7' + ''.join(secrets.choice('0123456789') for _ in range(15))
    DEVICE_ID_PATH.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    DEVICE_ID_PATH.write_text(value + '\n')
    DEVICE_ID_PATH.chmod(0o600)
    return value


def request(event, task_id, payload='', data=b'', seq_id=0):
    out = bytearray()
    out += base.encode_field_string(2, APP_KEY)
    out += base.encode_field_string(3, 'ASR')
    out += base.encode_field_string(5, event)
    if payload:
        out += base.encode_field_string(6, payload)
    if data:
        out += base.encode_field_bytes(7, data)
    out += base.encode_field_string(8, task_id)
    if seq_id:
        out += base.encode_field_int(9, seq_id)
    return bytes(out)


def session_config(did):
    return {
        'audio_info': {'channel': 1, 'format': 'pcm', 'sample_rate': 16000},
        'enable_punctuation': True,
        'enable_speech_rejection': False,
        'extra': {
            'app_name': 'oime_macos',
            'app_version': '1.0.2',
            'cell_compress_rate': 8,
            'device_brand': 'Apple',
            'device_id': did,
            'device_model': 'Mac',
            'disable_user_words': False,
            'enable_asr_format': True,
            'enable_asr_threepass': True,
            'enable_asr_twopass': True,
            'enable_print_chinese': True,
            'enable_text_filter': True,
            'finish_wait_offline_time': 1000,
            'format_space_at_newline': False,
            'input_mode': 'wave',
            'join_user_experience_improve_program': False,
            'max_wait_switch_offline_time': 4000,
            'offline_wait_online_interval_time': 200,
            'offline_wait_online_time': 1000,
            'os': 'macOS',
            'os_version': '15.6.0',
            'remove_space_between_han_eng': False,
            'remove_space_between_han_num': True,
            'retry_server_code': [],
            'strong_ddc': True,
            'use_twopass_retry': True,
        },
    }


def connect(did, timeout):
    query = urllib.parse.urlencode({
        'aid': AID,
        'device_id': did,
        'app_name': 'oime_macos',
        'channel': 'release',
        'device_platform': 'mac',
        'device_type': 'mac',
        'device_brand': 'Apple',
        'os': 'macOS',
        'os_version': '15.6.0',
        'version_code': '1.0.2',
        'version_name': '1.0.2',
        'update_version_code': '1',
        'build_number': '1.0.2',
        'app_version': '1.0.2',
    })
    url = 'wss://' + HOST + '/ocean/api/v1/ws?' + query
    return base.WebSocketClient(url, {
        'proto-version': 'v2',
        'sdk-version': '2',
        'x-tt-token': '',
        'x-tt-e-k': did + '+W',
        'x-custom-keepalive': 'true',
    }, timeout)


def wait_for(ws, expected, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = ws.recv_binary()
        if message is None:
            raise RuntimeError('websocket closed during ' + expected)
        parsed = base.parse_server_response(message)
        kind = parsed['message_type']
        if kind == expected:
            return parsed
        if kind in ('TaskFailed', 'SessionFailed'):
            raise RuntimeError(parsed['status_message'] or kind)
    raise RuntimeError('timeout waiting for ' + expected)


def main():
    timeout = int(os.getenv('VINPUT_ASR_TIMEOUT', '15'))
    grace = float(os.getenv('VINPUT_ASR_FINISH_GRACE_SECS', '4'))
    did = device_id()
    task_id = uuid.uuid4().hex
    ws = connect(did, timeout)
    state = {'partial': '', 'final': '', 'finished': False, 'error': None}
    lock = threading.Lock()
    stop = threading.Event()
    input_queue = queue.Queue()
    reader = None

    try:
        ws.send_binary(request('StartTask', task_id))
        wait_for(ws, 'TaskStarted', timeout)
        ws.send_binary(request('StartSession', task_id, json.dumps(
            session_config(did), ensure_ascii=False, separators=(',', ':'))))
        wait_for(ws, 'SessionStarted', timeout)
        write({'type': 'session_started'})

        def read_stdin():
            try:
                for line in sys.stdin:
                    input_queue.put(line)
            finally:
                input_queue.put(None)

        def read_results():
            try:
                while not stop.is_set():
                    message = ws.recv_binary()
                    if message is None:
                        break
                    parsed = base.parse_server_response(message)
                    kind = parsed['message_type']
                    if kind in ('SessionFinished', 'TaskFinished'):
                        with lock:
                            state['finished'] = True
                        break
                    if kind in ('TaskFailed', 'SessionFailed'):
                        with lock:
                            state['error'] = parsed['status_message'] or kind
                            state['finished'] = True
                        break
                    result = parsed.get('result')
                    if not isinstance(result, dict):
                        continue
                    results = result.get('results')
                    if not isinstance(results, list) or not results:
                        continue
                    # results[0] is the punctuated/ITN transcript. results[1]
                    # is the raw alternative; emitting both would duplicate text.
                    item = results[0]
                    if not isinstance(item, dict):
                        continue
                    text = item.get('text')
                    if not isinstance(text, str) or not text.strip():
                        continue
                    if item.get('is_interim') is False or item.get('is_vad_finished'):
                        with lock:
                            state['final'] = text
                        write({'type': 'final', 'text': text,
                               'segment_final': True, 'utterance_final': False})
                    else:
                        with lock:
                            if text == state['partial']:
                                continue
                            state['partial'] = text
                        write({'type': 'partial', 'text': text})
            except Exception as error:
                with lock:
                    if not state['error']:
                        state['error'] = type(error).__name__

        threading.Thread(target=read_stdin, daemon=True).start()
        reader = threading.Thread(target=read_results, daemon=True)
        reader.start()

        seq = 0
        pcm = bytearray()

        def send_chunk(chunk):
            nonlocal seq
            seq += 1
            ws.send_binary(request(
                'TaskRequest', task_id,
                json.dumps({'timestamp_ms': int(time.time() * 1000)}),
                chunk, seq))

        for line in iter(input_queue.get, None):
            if stop.is_set():
                break
            event = json.loads(line)
            if event.get('type') == 'audio':
                pcm.extend(base64.b64decode(event.get('audio_base64', '')))
                while len(pcm) >= CHUNK_BYTES:
                    send_chunk(bytes(pcm[:CHUNK_BYTES]))
                    del pcm[:CHUNK_BYTES]
            elif event.get('type') == 'finish':
                if pcm:
                    pcm.extend(b'\0' * (CHUNK_BYTES - len(pcm)))
                    send_chunk(bytes(pcm))
                    pcm.clear()
                ws.send_binary(request('FinishSession', task_id))
                deadline = time.monotonic() + grace
                while time.monotonic() < deadline:
                    with lock:
                        if state['finished'] or state['error']:
                            break
                    time.sleep(0.02)
                break
            elif event.get('type') == 'cancel':
                break
            else:
                raise ValueError('Unsupported event type')
    finally:
        try:
            ws.send_binary(request('FinishTask', task_id))
        except Exception:
            pass
        stop.set()
        try:
            ws.close()
        except Exception:
            pass
        if reader:
            reader.join(timeout=1.0)

    with lock:
        error = state['error']
        text = state['final'] or state['partial']
    if error:
        write({'type': 'error', 'message': str(error)})
        write({'type': 'closed'})
        return 1
    if text:
        write({'type': 'final', 'text': text,
               'segment_final': True, 'utterance_final': True})
    write({'type': 'closed'})
    return 0


# scripts/provider.py expects these adapter hooks.
def ensure_credentials(*args, **kwargs):
    return None


def ensure_healthy_credentials(*args, **kwargs):
    return None


def _invalidate_credentials_after_route_failure(state):
    return None


if __name__ == '__main__':
    raise SystemExit(main())
