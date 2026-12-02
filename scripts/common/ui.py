"""
User interface utilities for interactive prompts.

Provides functions for:
- Multi-choice selection prompts
- Text input with default values
- Consistent user interaction patterns
"""

import getpass
import sys


def prompt_choice(prompt_text: str, options: list[str]) -> str:
    """
    Prompt user to select from numbered options.

    Args:
        prompt_text: Question or instruction to display
        options: List of options to choose from

    Returns:
        Selected option string
    """
    print(f"\n{prompt_text}")
    for i, option in enumerate(options, 1):
        print(f"{i}. {option}")

    while True:
        choice = input(f"\nEnter choice (1-{len(options)}): ").strip()
        try:
            idx = int(choice) - 1
            if 0 <= idx < len(options):
                return options[idx]
        except ValueError:
            pass
        print(f"Invalid choice. Please enter a number between 1 and {len(options)}.")


def prompt_with_default(prompt_text: str, default: str = "", secret: bool = False) -> str:
    """
    Prompt user with optional default value.

    If a default is provided and the user enters nothing, the default is returned.
    If no default is provided, the prompt repeats until a value is entered.

    Args:
        prompt_text: Question or instruction to display
        default: Default value to use if user enters nothing
        secret: Read the input without echoing it

    Returns:
        User input or default value
    """
    ask = getpass.getpass if secret else input
    if default:
        display_default = default if len(default) <= 50 else default[:47] + "..."
        value = ask(f'{prompt_text} [current: "{display_default}"]: ').strip()
        return value if value else default
    else:
        value = ask(f"{prompt_text}: ").strip()
        while not value:
            print("This field is required.")
            value = ask(f"{prompt_text}: ").strip()
        return value


def discard_typeahead() -> None:
    """Drop keystrokes typed or pasted before the prompt appeared, so a stray paste can't land in the next answer."""
    try:
        if not sys.stdin.isatty():
            return
        if sys.platform == "win32":
            import msvcrt

            while msvcrt.kbhit():
                msvcrt.getwch()
            return
        import termios

        termios.tcflush(sys.stdin, termios.TCIFLUSH)
    except (ImportError, OSError, ValueError):
        pass  # no real terminal
