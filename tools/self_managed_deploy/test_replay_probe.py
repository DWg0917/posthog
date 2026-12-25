import json

import unittest
from unittest.mock import MagicMock, Mock, patch

from tools.self_managed_deploy import replay_probe


def location(kind="mp4", asset=12):
    return (
        f"https://lab.example.com/posthog-files/exports/{kind}/team-7/task-{asset}/abc-123.{kind}"
        "?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20250101T000000Z&X-Amz-Expires=300&X-Amz-Signature=" + "a" * 64
    )


def response(status, **data):
    result = Mock(status_code=status)
    result.json.return_value = data
    return result


class TestReplayDownloads(unittest.TestCase):
    @patch.object(replay_probe.time, "time", return_value=1735689604)
    def test_only_expected_object_and_live_signature_are_accepted(self, clock):
        url = location()
        self.assertEqual(replay_probe.signed_path(url, 7, 12, "mp4"), url.removeprefix("https://lab.example.com"))
        for change in [
            ("https://", "http://"),
            ("lab.example.com", "lab.example.com.example.net"),
            ("team-7", "team-8"),
            ("task-12", "task-123"),
            ("abc-123", "../other"),
            ("abc-123", "%2e%2e%2fother"),
            (".mp4", ".webm"),
            ("20250101", "20240101"),
            ("20250101", "20260101"),
            ("20250101", "20259902"),
            ("300", "0"),
            ("300", "3601"),
            ("300", "300&X-Amz-Expires=300"),
            ("300", "300&X-Amz-Signature="),
            ("a" * 64, "bad"),
            ("AWS4-HMAC-SHA256", "other"),
        ]:
            with self.subTest(change=change), self.assertRaises(RuntimeError):
                replay_probe.signed_path(url.replace(*change), 7, 12, "mp4")
        clock.return_value = 1735689900
        with self.assertRaises(RuntimeError):
            replay_probe.signed_path(url, 7, 12, "mp4")

    @patch.object(replay_probe.time, "time", return_value=1735689604)
    @patch.object(replay_probe, "MAX_SAMPLE_BYTES", 4)
    def test_download_is_bounded_and_never_follows_another_redirect(self, _clock):
        for status, content_type, chunks, succeeds in [
            (200, "video/mp4", [b"ab", b"cd"], True),
            (200, "video/mp4", [b"ab", b"cde"], False),
            (200, "text/html", [b"oops"], False),
            (302, "video/mp4", [b"ab"], False),
        ]:
            with self.subTest(status=status, content_type=content_type, chunks=chunks):
                pilot = Mock(endpoint="https://192.0.2.1")
                redirect = Mock(status_code=302, headers={"Location": location()})
                stream = MagicMock()
                download = stream.__enter__.return_value
                download.status_code = status
                download.headers = {"Content-Type": content_type}
                download.iter_content.return_value = chunks
                pilot.client.get.side_effect = [redirect, stream]
                if succeeds:
                    self.assertEqual(replay_probe.download(pilot, 7, 12, "mp4"), b"abcd")
                else:
                    with self.assertRaises(RuntimeError):
                        replay_probe.download(pilot, 7, 12, "mp4")
                self.assertEqual(pilot.client.get.call_count, 2)
                for call in pilot.client.get.call_args_list:
                    self.assertFalse(call.kwargs["allow_redirects"])
                    self.assertTrue(call.args[0].startswith(pilot.endpoint + "/"))

    @patch.object(replay_probe.subprocess, "run")
    def test_offline_decoder_requires_the_expected_codec_and_multiple_frames(self, run):
        for codec, frames, width, error, succeeds in [
            ("h264", "16", 640, b"", True),
            ("vp9", "16", 640, b"", False),
            ("h264", "1", 640, b"", False),
            ("h264", "0", 640, b"", False),
            ("h264", "N/A", 640, b"", False),
            ("h264", "16", 0, b"", False),
            ("h264", "16", 640, b"invalid data", False),
        ]:
            with self.subTest(codec=codec, frames=frames, width=width, error=error):
                stream = {"codec_name": codec, "width": width, "height": 360, "nb_read_frames": frames}
                run.return_value = Mock(returncode=0, stderr=error, stdout=json.dumps({"streams": [stream]}).encode())
                if succeeds:
                    replay_probe.decode(b"sample", "mp4", sudo=True)
                else:
                    with self.assertRaises(RuntimeError):
                        replay_probe.decode(b"sample", "mp4", sudo=True)
        args = run.call_args.args[0]
        self.assertEqual(args[:3], ["sudo", "-n", "docker"])
        self.assertEqual(args[args.index("--network") + 1], "none")
        self.assertEqual(args[args.index("--pull") + 1], "never")
        self.assertIn("--cap-drop=ALL", args)
        self.assertEqual(run.call_args.kwargs["input"], b"sample")


class TestVideoExports(unittest.TestCase):
    @patch.object(replay_probe.time, "sleep")
    @patch.object(replay_probe, "download", return_value=b"sample")
    @patch.object(replay_probe, "decode")
    def test_each_format_waits_for_its_own_export(self, decode, download, sleep):
        pilot = Mock()
        responses = []
        for asset, mime in enumerate(["video/mp4", "video/webm", "image/gif"], start=1):
            responses.append(response(201, id=asset))
            responses.extend(response(200, id=asset, export_format=mime, has_content=b) for b in [False, True])
        pilot.request.side_effect = responses
        replay_probe.verify_video_exports(pilot, 7, "session", sudo=False)
        self.assertEqual(sleep.call_count, 3)
        for index, kind in enumerate(["mp4", "webm", "gif"]):
            create = pilot.request.call_args_list[index * 3]
            self.assertEqual(create.args[0], "/api/projects/7/exports")
            self.assertEqual(create.args[1]["export_context"]["session_recording_id"], "session")
            self.assertEqual(create.args[1]["export_format"], replay_probe.FORMATS[kind])
            self.assertEqual(download.call_args_list[index].args, (pilot, 7, index + 1, kind))
            self.assertEqual(decode.call_args_list[index].args, (b"sample", kind))

    @patch.object(replay_probe, "download")
    def test_malformed_or_failed_exports_never_reach_storage(self, download):
        good = {"id": 12, "export_format": "video/mp4", "has_content": True}
        for changed in [
            {"id": 13},
            {"export_format": "video/webm"},
            {"exception": "render error"},
            {"has_content": "true"},
        ]:
            with self.subTest(changed=changed), self.assertRaises(RuntimeError):
                pilot = Mock()
                pilot.request.side_effect = [response(201, id=12), response(200, **(good | changed))]
                replay_probe.verify_video_exports(pilot, 7, "session", sudo=False)
        download.assert_not_called()
