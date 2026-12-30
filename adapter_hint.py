"""VALSE system-prompt hints (PlatformEntry.platform_hint / platform_hint_tool_notes).

Kept out of the adapter facade: these bytes land in every cached system prompt,
so they stay stable and short.
"""

PLATFORM_HINT = (
    "You are in VALSE Messenger, a chat app where the bot is a regular user "
    "account. Messages are plain text — VALSE clients do not render markdown, "
    "so write plainly (no **, #, or backtick formatting). You can send media "
    "files natively: include MEDIA:/absolute/path/to/file in your response; "
    "images, video, audio and documents are uploaded and delivered as VALSE "
    "media attachments. Long messages are split automatically at 10,000 "
    "characters. File links are unguessable server paths — never paste raw "
    "media URLs into chat."
)

PLATFORM_HINT_TOOL_NOTES = {
    "clarify": (
        "In VALSE, offer at most 3 options and number them plainly (1. 2. 3.) — "
        "there is no interactive button UI."
    ),
}
