# src/dataverse_apis/core/services/utils.py
from __future__ import annotations
from urllib.parse import urlparse

def confirm_production_execution(app_name: str = "Dataverse APIs") -> bool:
    """
    Shows an OK/Cancel warning dialog to confirm running in PROD.
    Returns True if user confirms, False otherwise.
    Falls back to console prompt if GUI is unavailable.
    """
    message = (
        "WARNING: This action will run in PRODUCTION.\n\n"
        "Do you want to continue?"
    )

    # Try GUI (Tkinter)
    try:
        import tkinter as tk
        from tkinter import messagebox

        root = tk.Tk()
        root.withdraw()           # hide main window
        root.attributes("-topmost", True)

        result = messagebox.askokcancel(
            title=f"{app_name} - Production Confirmation",
            message=message,
            icon="warning",
        )

        root.destroy()
        return bool(result)

    except Exception:
        # Fallback to console (headless/no GUI)
        print("\n" + "=" * 60)
        print(message)
        print("=" * 60)
        ans = input("Type 'YES' to continue, or anything else to cancel: ").strip().upper()
        return ans == "YES"

def detect_environment_from_url(url: str) -> str:
    hostname = (urlparse(url).hostname or "").lower()
    
    if "uat" in hostname:
        return "UAT"
    return "PROD"