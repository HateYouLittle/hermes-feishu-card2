"""Inline tool chips must not split an in-flight sentence/line when tool events fire mid-stream."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_card_stream as _cs  # noqa: E402,F401

from hermes_feishu_card2.card_stream import CardStreamSession, StreamState  # noqa: E402


def _session(**kw):
    params = dict(
        transport=_cs.FakeCardKitTransport(),
        chat_id="oc_snap",
        show_thinking=False,
        show_tool_timeline=False,
        inline_tool_chips=True,
        footer_stats=False,
        throttle_ms=0,
        thinking_throttle_ms=0,
        qps_limit=1000.0,
    )
    params.update(kw)
    return CardStreamSession(**params)


class TestChipBoundarySnap(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        if hasattr(_cs, "clear_hermes_session_env"):
            _cs.clear_hermes_session_env(self)

    async def test_tool_event_mid_stream_does_not_split_in_flight_sentence(self):
        """Screenshot repro: first stream frame ends at '先加载本' when skill_view x2 starts;
        the next cumulative frame completes the sentence. The chips belong AFTER the
        completed sentence, never between '本' and '机'."""
        sess = _session()
        full = "先加载本机 Hermes 原地更新相关技能，确认当前安装与升级方式："
        await sess.handle_frame(full[:4], finalize=False)
        self.assertEqual(sess.state, StreamState.STREAMING)
        for _ in range(2):
            await sess.record_tool_start("skill_view", {"name": "hermes-inplace-upgrade"})
            await sess.record_tool_end("skill_view")
        await sess.handle_frame(full, finalize=False)

        rendered = sess._render_with_chips(sess.full_text)
        self.assertIn(full, rendered, "chips must not split the in-flight sentence")
        self.assertLess(rendered.index(full), rendered.index("skill_view"), "chips belong after the sentence they interrupted")

    async def test_strong_end_preferred_over_lead_in_colon_on_same_line(self):
        s = _session()
        full = "先查版本：v1.1.2。然后继续下一句。"
        await s.handle_frame("先查版本：v1.", finalize=False)
        await s.record_tool_start("terminal", {"cmd": "hermes --version"})
        await s.record_tool_end("terminal")
        await s.handle_frame(full, finalize=False)
        out = s._render_with_chips(s.full_text)
        # Strong ender ('。') later on the line wins: chip goes after the whole sentence,
        # before '然后继续下一句。'
        self.assertLess(out.index("v1.1.2。"), out.index("terminal"))
        self.assertLess(out.index("terminal"), out.index("然后继续"))

    async def test_second_tool_after_first_sentence_keeps_chip_order(self):
        s = _session()
        full = "先做准备检查版本。再写补丁脚本验证。"
        await s.handle_frame("先做", finalize=False)
        await s.record_tool_start("terminal", {"cmd": "a"})
        await s.record_tool_end("terminal")
        await s.handle_frame("先做准备检查版本。再", finalize=False)
        await s.record_tool_start("patch", {"file": "x"})
        await s.record_tool_end("patch")
        await s.handle_frame(full, finalize=False)
        out = s._render_with_chips(s.full_text)
        self.assertIn("先做准备检查版本。", out)
        self.assertIn("再写补丁脚本验证。", out)
        self.assertLess(out.index("terminal"), out.index("patch"))

    async def test_completed_sentence_boundary_and_offset_zero_untouched(self):
        s = _session()
        full = "先检查：结果正常。"
        await s.handle_frame("先检查：", finalize=False)
        await s.record_tool_start("terminal", {"cmd": "a"})
        await s.record_tool_end("terminal")
        await s.handle_frame(full, finalize=False)
        out = s._render_with_chips(s.full_text)
        self.assertLess(out.index("先检查："), out.index("terminal"))
        self.assertLess(out.index("terminal"), out.index("结果正常。"))
        # offset 0 (tool before any prose) stays before prose
        s0 = _session()
        await s0.handle_frame("", finalize=False)
        await s0.record_tool_start("skill_view", {"name": "x"})
        await s0.record_tool_end("skill_view")
        await s0.handle_frame("正文第一句。", finalize=False)
        out0 = s0._render_with_chips(s0.full_text)
        self.assertLess(out0.index("skill_view"), out0.index("正文第一句"))

    def test_version_numbers_not_treated_as_sentence_ends(self):
        from hermes_feishu_card2.card_stream import _snap_mid_sentence
        t = "先看 v1.1.2 是否最新。"
        self.assertEqual(_snap_mid_sentence(t, 3), t.index("。") + 1)

    async def _stream_with_tool_after(self, prefix: str, full: str, name: str):
        s = _session()
        await s.handle_frame(prefix, finalize=False)
        await s.record_tool_start(name, {"q": name})
        await s.record_tool_end(name)
        await s.handle_frame(full, finalize=False)
        return s

    async def test_snap_never_inverts_chronology_across_tools(self):
        # Reviewer M1: toolA fires after frame1 '先看版'; toolB after frame2 '先看版本：' (weak boundary).
        s = _session()
        full = "先看版本：然后执行。后续说明。"
        await s.handle_frame("先看版", finalize=False)
        await s.record_tool_start("tool_a", {}); await s.record_tool_end("tool_a")
        await s.handle_frame("先看版本：", finalize=False)
        await s.record_tool_start("tool_b", {}); await s.record_tool_end("tool_b")
        await s.handle_frame(full, finalize=False)
        out = s._render_with_chips(s.full_text)
        self.assertLess(out.index("tool_a"), out.index("tool_b"), f"chronology inverted:\n{out}")

    async def test_snap_never_swallows_following_open_delimiters(self):
        # Reviewer M2: '*' and '"' can open emphasis/quotes in the next clause.
        for tail in ("*强调*内容。", '"下一句" 内容。', "**粗体**内容。"):
            with self.subTest(tail=tail):
                s = await self._stream_with_tool_after("第一句", "第一句结束。" + tail, "tool_x")
                out = s._render_with_chips(s.full_text)
                self.assertNotIn("结束。*\n", out)
                self.assertNotIn('结束。"\n', out)
                self.assertIn("第一句结束。", out.split("<text_tag", 1)[0])

    async def test_snap_skips_inline_code_spans(self):
        # Reviewer S1: do not land inside inline code (missing backtick closer / ';' or ':' in span).
        cases = [
            ("看配置 ", "看配置 `version.` 文件内容。", "`version.`"),
            ("看 ", "看 `git status; git diff` 这条命令输出", "`git status; git diff`"),
            ("配置项 ", "配置项 `retry: 3` 表示重试", "`retry: 3`"),
        ]
        for prefix, full, span in cases:
            with self.subTest(full=full):
                s = await self._stream_with_tool_after(prefix, full, "tool_c")
                out = s._render_with_chips(s.full_text)
                self.assertIn(span, out, f"inline code span broken:\n{out}")

    async def test_repeated_terminators_and_abbreviations_and_ascii_period(self):
        for prefix, full, head_before_chip in [
            ("What", "What?! Really.", "What?!"),
            ("好的", "好的！！马上处理。", "好的！！"),
            ("Use ", "Use e.g. this option carefully.", "Use e.g. this option carefully."),
            ("U.S", "U.S. regulations apply here.", "U.S. regulations apply here."),
            ("OK.", "OK.然后继续处理。", "OK."),
        ]:
            with self.subTest(full=full):
                s = await self._stream_with_tool_after(prefix, full, "tool_r")
                out = s._render_with_chips(s.full_text)
                before_chip = out.split("<text_tag", 1)[0].strip()
                self.assertEqual(before_chip, head_before_chip, f"bad snap:\n{out}")

    async def test_repro_puts_complete_sentence_to_real_md_body_transport(self):
        # Observable outbound payload check (reviewer S3): verify md_body PUT content.
        tr = _cs.FakeCardKitTransport()
        s = _session(transport=tr)
        full = "先加载本机 Hermes 原地更新相关技能，确认当前安装与升级方式："
        await s.handle_frame(full[:4], finalize=False)
        for _ in range(2):
            await s.record_tool_start("skill_view", {"name": "x"}); await s.record_tool_end("skill_view")
        await s.handle_frame(full, finalize=False)
        puts = [c["body"]["content"] for c in tr.calls
                if (c.get("uri") or "").endswith("/content") and (c.get("paths") or {}).get("element_id") == "md_body"]
        self.assertTrue(puts, "expected md_body PUTs")
        last = puts[-1]
        self.assertIn(full, last)
        self.assertLess(last.index(full), last.index("skill_view"))

    async def test_snap_weak_punct_line_end_and_newline_behaviors(self):
        # weak-only fallback (colon, no strong ender in line) and line_end fallback (no terminator).
        for prefix, full, before_chip, after_chip in [
            ("先看", "先看流程：准备发布", "先看流程：", "准备发布"),
            ("hello", "hello world done\nnext line", "hello world done", "next line"),
        ]:
            with self.subTest(full=full):
                s = await self._stream_with_tool_after(prefix, full, "tool_w")
                out = s._render_with_chips(s.full_text)
                before = out.split("<text_tag", 1)[0].strip()
                rest = out.split("</text_tag>", 1)[1] if "</text_tag>" in out else ""
                self.assertTrue(before.endswith(before_chip), f"before={before!r}")
                self.assertIn(after_chip, rest)

    async def test_frame_ending_inside_inline_code_never_splits_the_span(self):
        # Closure review R-S1: frame ends mid-code-span (even right after a '.' inside code).
        for prefix, full, span in [
            ("运行 `git ", "运行 `git log -n 1; git diff` 查看差异详情", "`git log -n 1; git diff`"),
            ("运行 `ver.", "运行 `ver. 1; more` 查看输出", "`ver. 1; more`"),
            ("读 `a: ", "读 `a: 1; b` 后的解释文字。", "`a: 1; b`"),
        ]:
            with self.subTest(full=full):
                s = await self._stream_with_tool_after(prefix, full, "tool_in_code")
                out = s._render_with_chips(s.full_text)
                self.assertIn(span, out, f"span broken:\n{out}")
                chip_pos = out.index("tool_in_code")
                self.assertGreater(chip_pos, out.index(span) + len(span), f"chip landed inside span:\n{out}")

    async def test_long_single_line_many_tools_snap_is_bounded_in_time(self):
        # Closure review R-S2 (perf guard; generous bound for CI noise — was ~356ms before caching).
        import time as _time

        line = ("x" * 20_000) + "。"
        s = _session()
        s.full_text = line
        s._tool_entries = []
        s._tool_offsets = []
        for i in range(50):
            s._tool_entries.append({"tool": f"t{i}", "preview": "", "status": "done"})
            s._tool_offsets.append(10 + i * 100)
        t0 = _time.perf_counter()
        segs = s._splice_chips_segments(line, base=0)
        elapsed_ms = (_time.perf_counter() - t0) * 1000
        self.assertLess(elapsed_ms, 150.0, f"slow snap: {elapsed_ms:.1f}ms")
        prose = "".join(seg for kind, seg in segs if kind == "prose")
        self.assertEqual(prose.replace("\n", ""), line)

    async def test_open_delimiter_cases_keep_following_clause_intact(self):
        # Positive tail-intact assertion for M2 (complements negative checks).
        s = await self._stream_with_tool_after("第一句", "第一句结束。*强调*内容。", "tool_x")
        out = s._render_with_chips(s.full_text)
        rest = out.split("</text_tag>", 1)[1]
        self.assertIn("*强调*内容。", rest)

    def test_cached_and_uncached_snap_agree_at_span_boundary_and_cr_runs(self):
        from hermes_feishu_card2.card_stream import _snap_mid_sentence

        text = "a。b；c: d! e? `x.y` f……\nnext"
        pos = text.index("`")  # exactly at span start, right after '?'
        cache: dict = {}
        warm = _snap_mid_sentence(text, pos, line_cache=cache)
        # now key cached for this line
        cold = _snap_mid_sentence(text, pos)
        hot = _snap_mid_sentence(text, pos, line_cache=cache)
        self.assertEqual(pos, 13)
        self.assertEqual(cold, pos)
        self.assertEqual(warm, pos)
        self.assertEqual(hot, pos)
        # strictly inside the span (after '.') is still deferred past the span identically
        inside = text.index(".y") + 1
        c_in, h_in = _snap_mid_sentence(text, inside), _snap_mid_sentence(text, inside, line_cache=cache)
        self.assertEqual(c_in, h_in)
        self.assertGreater(c_in, text.index("`x.y`") + len("`x.y`"))
        # consecutive '\r' before '\n' never pushes an offset backwards
        cr = "abc\r\r\nnext"
        for p in (4, 5):
            self.assertGreaterEqual(_snap_mid_sentence(cr, p), p)
            self.assertGreaterEqual(_snap_mid_sentence(cr, p, line_cache={}), p)
