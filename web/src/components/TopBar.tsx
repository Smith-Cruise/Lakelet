import { ExternalLink, Moon, Sun } from "lucide-react";
import { Button } from "./ui/button";
import { writeStorage } from "../store";

function toggleTheme() {
  const dark = document.documentElement.classList.toggle("dark");
  writeStorage("lakelet.theme", dark ? "dark" : "light");
}

export function TopBar() {
  return (
    <header className="flex shrink-0 items-center gap-3 px-4 py-3.5">
      <img src="/favicon.svg" alt="" width="34" height="34" />
      <span className="font-head text-2xl tracking-tight">Lakelet</span>
      <span className="border-l border-divider pl-3 text-sm text-muted-foreground">SQL console</span>
      <nav aria-label="Console tools" className="ml-auto flex items-center gap-3">
        <Button variant="outline" size="icon" onClick={toggleTheme}>
          <Moon className="dark:hidden" />
          <Sun className="hidden dark:block" />
          <span className="sr-only dark:hidden">Switch to dark mode</span>
          <span className="sr-only hidden dark:block">Switch to light mode</span>
        </Button>
        <Button variant="outline" asChild>
          <a href="https://lakelet.dev/" target="_blank" rel="noreferrer">Docs <ExternalLink /></a>
        </Button>
      </nav>
    </header>
  );
}
