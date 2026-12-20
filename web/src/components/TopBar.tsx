import { ExternalLink, Moon, Sun, SunMoon } from "lucide-react";
import { Button } from "./ui/button";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  DropdownMenuTrigger,
} from "./ui/dropdown-menu";
import { useThemeMode, type ThemeMode } from "../lib/theme";

const THEME_LABELS: Record<ThemeMode, string> = {
  system: "System",
  light: "Light",
  dark: "Dark",
};

export function TopBar() {
  const [mode, setMode] = useThemeMode();
  const label = `Theme: ${THEME_LABELS[mode]}`;

  return (
    <header className="flex shrink-0 items-center gap-3 px-4 py-3.5">
      <img src="/favicon.svg" alt="" width="34" height="34" />
      <span className="font-head text-2xl tracking-tight">Lakelet</span>
      <span className="border-l border-divider pl-3 text-sm text-muted-foreground">SQL console</span>
      <nav aria-label="Console tools" className="ml-auto flex items-center gap-3">
        <DropdownMenu>
          <DropdownMenuTrigger asChild>
            <Button variant="outline" size="icon" aria-label={label} title={label}>
              {mode === "system" ? <SunMoon /> : mode === "light" ? <Sun /> : <Moon />}
            </Button>
          </DropdownMenuTrigger>
          <DropdownMenuContent align="end" sideOffset={8} className="min-w-36">
            <DropdownMenuRadioGroup value={mode} onValueChange={(value) => setMode(value as ThemeMode)}>
              <DropdownMenuRadioItem
                value="system"
                className="data-[state=checked]:bg-primary data-[state=checked]:text-primary-foreground"
              >
                <SunMoon />
                System
              </DropdownMenuRadioItem>
              <DropdownMenuRadioItem
                value="light"
                className="data-[state=checked]:bg-primary data-[state=checked]:text-primary-foreground"
              >
                <Sun />
                Light
              </DropdownMenuRadioItem>
              <DropdownMenuRadioItem
                value="dark"
                className="data-[state=checked]:bg-primary data-[state=checked]:text-primary-foreground"
              >
                <Moon />
                Dark
              </DropdownMenuRadioItem>
            </DropdownMenuRadioGroup>
          </DropdownMenuContent>
        </DropdownMenu>
        <Button variant="outline" asChild>
          <a href="https://lakelet.dev/" target="_blank" rel="noreferrer">Docs <ExternalLink /></a>
        </Button>
      </nav>
    </header>
  );
}
