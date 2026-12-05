# Local ASR fixes

These files are local workarounds for the unofficial Doubao ASR path.

## FinishTask

`vinput-registry-finish-task.patch` applies to the external adapter at
`work/asr/vinput-registry/resources/providers/doubaoime/streaming/entry.py`.

The official client sends:

```text
FinishSession → final / SessionFinished → FinishTask → close
```

Without `FinishTask`, the server can keep the task counted against the
per-device concurrency quota until its timeout.

Apply from the adapter repository root:

```sh
git apply /data/project/doubao-ime-linux/patches/vinput-registry-finish-task.patch
```

## macOS fallback

`macos_entry.py` is a copy of the local macOS-protocol adapter. The active copy
is `work/asr/macos_entry.py`, and `config.local.json` points `asr_entry` at it.

It speaks the same JSONL protocol as the Android adapter, uses `aid=685343`,
`appkey=OrnqKvSSrs`, raw 16 kHz mono PCM, does not register a device, and sends
`FinishTask` before closing.

Both paths are unofficial and may break when the service changes.
