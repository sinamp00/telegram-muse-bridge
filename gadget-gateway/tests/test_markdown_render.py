"""Regression tests for Markdown -> Telegram HTML rendering and its fallback.

1. ``markdown_to_telegram_html`` must always emit properly nested tags.
   Overlapping emphasis such as ``***x***`` or ``**a *b** c*`` used to produce
   ``<b><i>x</b></i>``, which Telegram rejects ("can't parse entities").
2. Inline code must never wrap a fenced block (``<code><pre>`` is invalid).
3. When Telegram still rejects HTML, the plain-text retry must be readable:
   no raw ``<b>`` tags and no ``&#x27;`` / ``&lt;`` entities.
"""

from __future__ import annotations

import random
import sys
import types
import unittest
from html.parser import HTMLParser
from pathlib import Path

GATEWAY_DIR = Path(__file__).resolve().parent.parent
if str(GATEWAY_DIR) not in sys.path:
    sys.path.insert(0, str(GATEWAY_DIR))

# telegram_bot.py imports fcntl; allow the pure-text helpers to load on any OS.
sys.modules.setdefault("fcntl", types.ModuleType("fcntl"))

import tg_api  # noqa: E402

_ALLOWED = {"b", "i", "s", "u", "code", "pre", "a"}


class _NestingValidator(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.stack: list[str] = []
        self.error: str | None = None

    def handle_starttag(self, tag, attrs):  # noqa: ANN001
        if tag not in _ALLOWED:
            self.error = self.error or f"unsupported tag <{tag}>"
        inside_code = "code" in self.stack or ("pre" in self.stack and tag != "code")
        if inside_code:
            self.error = self.error or f"<{tag}> nested inside code/pre"
        self.stack.append(tag)

    def handle_endtag(self, tag):  # noqa: ANN001
        if not self.stack or self.stack[-1] != tag:
            self.error = self.error or f"misnested </{tag}> with open {self.stack}"
        else:
            self.stack.pop()


def _validate(rendered: str) -> str | None:
    v = _NestingValidator()
    v.feed(rendered)
    v.close()
    if v.error:
        return v.error
    if v.stack:
        return f"unclosed {v.stack}"
    if "\x00" in rendered:
        return "placeholder leaked"
    return None


@unittest.skipIf(tg_api._MD_TO_HTML is None, "telegram_bot.py helpers unavailable")
class MarkdownRenderTests(unittest.TestCase):
    def render(self, text: str) -> str:
        return tg_api._MD_TO_HTML(text)

    def test_overlapping_emphasis_is_properly_nested(self) -> None:
        cases = {
            "***both***": "<b><i>both</i></b>",
            "**bold *italic** text*": "<b>bold <i>italic</i></b><i> text</i>",
            "~~a *b~~ c*": "<s>a <i>b</i></s><i> c</i>",
        }
        for md, expected in cases.items():
            with self.subTest(md=md):
                out = self.render(md)
                self.assertEqual(out, expected)
                self.assertIsNone(_validate(out))

    def test_common_markdown_still_renders(self) -> None:
        self.assertEqual(self.render("a **b** c *d* e"), "a <b>b</b> c <i>d</i> e")
        self.assertEqual(self.render("# Title"), "<b>Title</b>")
        self.assertEqual(self.render("`x<y`"), "<code>x&lt;y</code>")
        self.assertEqual(
            self.render("[docs](https://e.com)"), '<a href="https://e.com">docs</a>'
        )
        self.assertIn("__init__", self.render("call __init__ now"))

    def test_inline_code_never_wraps_fenced_block(self) -> None:
        fence = "`" * 4
        out = self.render(f"{fence}\nx\n{fence}")
        self.assertIsNone(_validate(out), out)
        self.assertNotIn("<code><pre>", out)

    def test_randomized_markdown_always_valid(self) -> None:
        rng = random.Random(20261218)
        tokens = ["**", "*", "__", "~~", "`", "[", "](https://e.com)", "# ", "\n",
                  "a", "b c", "<", ">", "&", "```\n", "```py\n", "````\n", "'"]
        for _ in range(5000):
            md = "".join(rng.choice(tokens) for _ in range(rng.randint(1, 14)))
            out = self.render(md)
            err = _validate(out)
            self.assertIsNone(err, f"{md!r} -> {out!r}: {err}")


class PlainTextFallbackTests(unittest.IsolatedAsyncioTestCase):
    def test_html_to_plain_text(self) -> None:
        self.assertEqual(
            tg_api.html_to_plain_text("<b>It&#x27;s</b> &lt;ok&gt; &amp; fine"),
            "It's <ok> & fine",
        )
        self.assertEqual(
            tg_api.html_to_plain_text('<a href="https://e.com/?a=1&amp;b=2">docs</a>'),
            "docs (https://e.com/?a=1&b=2)",
        )
        self.assertEqual(
            tg_api.html_to_plain_text('<a href="https://x.io">https://x.io</a>'),
            "https://x.io",
        )
        self.assertEqual(
            tg_api.html_to_plain_text('<pre><code class="language-py">a &lt; b</code></pre>'),
            "a < b",
        )

    async def test_send_message_parse_error_retries_with_readable_text(self) -> None:
        client = tg_api.TelegramClient("123456:FALLBACK_TEST_TOKEN_ABCDEFGHIJ")
        sent: list[dict] = []

        async def fake_call(method, payload=None, timeout=10.0):  # noqa: ANN001
            sent.append(dict(payload or {}))
            if len(sent) == 1:
                raise RuntimeError(
                    "Telegram HTTP 400 on sendMessage: Bad Request: can't parse entities"
                )
            return {"message_id": 1}

        client.call = fake_call  # type: ignore[method-assign]
        await client.send_message(1001, "<b>It&#x27;s</b> &lt;fine&gt;", parse_mode="HTML")
        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[0]["parse_mode"], "HTML")
        self.assertNotIn("parse_mode", sent[1])
        self.assertEqual(sent[1]["text"], "It's <fine>")


if __name__ == "__main__":
    unittest.main()
