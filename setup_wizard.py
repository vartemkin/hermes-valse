"""Interactive ``hermes setup`` wizard."""

from __future__ import annotations


def interactive_setup() -> None:
    """Guide the user through VALSE bot setup (API + account, allowlist, home chat)."""
    from hermes_cli.config import remove_env_value, save_env_value
    from hermes_cli.cli_output import prompt, prompt_yes_no, print_header, print_info, print_success
    from hermes_cli.setup_platforms import declines_reconfigure

    print_header("VALSE Messenger")
    if declines_reconfigure("VALSE", "Reconfigure VALSE?", "VALSE_BOT_PASSWORD"):
        return
    print_info("A VALSE bot is a regular account. Create it once from your own account:",
               "   POST <api>/messenger/bot/create  {\"id\":\"mybot\",\"name\":\"My bot\",\"password\":\"...\"}",
               "   It logs in as bot-mybot@bot.local with that password.")
    print()
    api_url = prompt("VALSE API URL (e.g. https://web.valse.me/api/v1)").strip().rstrip("/")
    if api_url:
        save_env_value("VALSE_API_URL", api_url)
    email = prompt("VALSE bot email (bot-<slug>@bot.local)").strip()
    if email:
        save_env_value("VALSE_BOT_EMAIL", email)
    password = prompt("VALSE bot password", password=True)
    if not password:
        return
    save_env_value("VALSE_BOT_PASSWORD", password)
    print_success("VALSE account saved")
    print()
    print_info("🔒 Security: Restrict who can use your bot",
               "   VALSE user ids appear as senderId in messages your bot receives.",
               "   Open a chat with the bot to learn its own id.")
    print()
    allowed_users = prompt("Allowed user IDs (comma-separated, leave empty for open access)")
    if allowed_users:
        save_env_value("VALSE_ALLOWED_USERS", allowed_users.replace(" ", ""))
        print_success("VALSE allowlist configured")
    elif not prompt_yes_no("No allowlist - anyone who can message the bot can use it. Continue?", False):
        print_info("Set VALSE_ALLOWED_USERS later and restart the gateway.")
    print()
    print_info("📬 Home chat: where Hermes delivers cron job results and notifications.",
               "   Send the bot a message, or create a direct chat via chat.create, then use its chat id.",
               "   You can also set this later by typing /sethome in a VALSE chat.")
    home_channel = prompt("Home chat ID (leave empty to set later with /sethome)").strip()
    if home_channel:
        save_env_value("VALSE_HOME_CHANNEL", home_channel)
    elif remove_env_value("VALSE_HOME_CHANNEL"):
        print_info("Home chat cleared.")
    print_info("   Open config in your editor:  hermes config edit")
