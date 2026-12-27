import { useSyncExternalStore } from "react";

export type ThemeMode = "system" | "light" | "dark";

const LEGACY_THEME_KEY = "lakelet.theme";
const THEME_MODE_KEY = "lakelet.theme-mode";

const systemTheme = matchMedia("(prefers-color-scheme: dark)");
const listeners = new Set<() => void>();

function readStoredMode(): ThemeMode {
  try {
    const value = localStorage.getItem(THEME_MODE_KEY);
    if (value === "light" || value === "dark") {
      return value;
    }
  } catch {
    // Storage may be blocked in private browsing; fall back to system mode.
  }
  return "system";
}

function applyTheme(mode: ThemeMode): void {
  const dark = mode === "dark" || (mode === "system" && systemTheme.matches);
  document.documentElement.classList.toggle("dark", dark);
}

function notify(): void {
  for (const listener of listeners) {
    listener();
  }
}

try {
  // Remove the legacy two-state override so previous clicks do not trap users out of system mode.
  localStorage.removeItem(LEGACY_THEME_KEY);
} catch {
  // Ignore storage access errors.
}

let currentMode: ThemeMode = readStoredMode();
applyTheme(currentMode);

systemTheme.addEventListener("change", () => {
  if (currentMode === "system") {
    applyTheme("system");
  }
});

window.addEventListener("storage", (event) => {
  if (event.key === THEME_MODE_KEY || event.key === null) {
    currentMode = readStoredMode();
    applyTheme(currentMode);
    notify();
  }
});

export function setThemeMode(mode: ThemeMode): void {
  currentMode = mode;
  try {
    if (mode === "system") {
      localStorage.removeItem(THEME_MODE_KEY);
    } else {
      localStorage.setItem(THEME_MODE_KEY, mode);
    }
  } catch {
    // Applying the choice in memory still works when storage is unavailable.
  }
  applyTheme(mode);
  notify();
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

function getSnapshot(): ThemeMode {
  return currentMode;
}

export function useThemeMode(): [ThemeMode, (mode: ThemeMode) => void] {
  const mode = useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
  return [mode, setThemeMode];
}
