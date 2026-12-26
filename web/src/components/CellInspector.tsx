import { useEffect, useMemo, useRef, useState } from "react";
import { Check, Copy, X } from "lucide-react";
import { Button } from "./ui/button";
import type { ResultColumn } from "../lib/result";

export interface InspectedCell {
  colKey: string;
  column: ResultColumn;
  /** 1-based row position matching the pinned row-number column and CSV output. */
  rowNumber: number;
  value: string | null;
}

interface CellInspectorProps {
  cell: InspectedCell;
  onClose: () => void;
}

/**
 * Pretty-print a JSON object or array with 2-space indentation while preserving
 * every string and number token verbatim (avoiding IEEE-754 double precision
 * loss on 64-bit integers and high-precision decimals).
 */
function formatLosslessJson(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) {
    return null;
  }
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (typeof parsed !== "object" || parsed === null) {
      return null;
    }
  } catch {
    return null;
  }

  let out = "";
  let depth = 0;
  let i = 0;
  const len = trimmed.length;

  const skipWhitespace = (from: number): number => {
    let idx = from;
    while (idx < len) {
      const ch = trimmed[idx];
      if (ch !== " " && ch !== "\t" && ch !== "\n" && ch !== "\r") {
        break;
      }
      idx += 1;
    }
    return idx;
  };

  while (i < len) {
    const ch = trimmed[i];
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r") {
      i += 1;
      continue;
    }
    if (ch === '"') {
      const start = i;
      i += 1;
      while (i < len) {
        if (trimmed[i] === "\\") {
          i += 2;
        } else if (trimmed[i] === '"') {
          i += 1;
          break;
        } else {
          i += 1;
        }
      }
      out += trimmed.slice(start, i);
      continue;
    }
    if (ch === "{" || ch === "[") {
      const close = ch === "{" ? "}" : "]";
      const next = skipWhitespace(i + 1);
      if (trimmed[next] === close) {
        out += ch + close;
        i = next + 1;
      } else {
        depth += 1;
        out += `${ch}\n${"  ".repeat(depth)}`;
        i += 1;
      }
      continue;
    }
    if (ch === "}" || ch === "]") {
      depth -= 1;
      out += `\n${"  ".repeat(depth)}${ch}`;
      i += 1;
      continue;
    }
    if (ch === ",") {
      out += `,\n${"  ".repeat(depth)}`;
      i += 1;
      continue;
    }
    if (ch === ":") {
      out += ": ";
      i += 1;
      continue;
    }
    const start = i;
    while (i < len) {
      const c = trimmed[i];
      if (
        c === " " ||
        c === "\t" ||
        c === "\n" ||
        c === "\r" ||
        c === "," ||
        c === "}" ||
        c === "]" ||
        c === ":"
      ) {
        break;
      }
      i += 1;
    }
    out += trimmed.slice(start, i);
  }

  return out;
}

export function CellInspector({ cell, onClose }: CellInspectorProps) {
  const [pretty, setPretty] = useState(true);
  const [copied, setCopied] = useState(false);
  const copyTimer = useRef<ReturnType<typeof setTimeout> | undefined>(undefined);

  const formattedJson = useMemo(
    () => (cell.value === null ? null : formatLosslessJson(cell.value)),
    [cell.value],
  );

  useEffect(() => {
    setCopied(false);
    clearTimeout(copyTimer.current);
  }, [cell.colKey, cell.rowNumber, cell.value]);

  useEffect(() => {
    return () => clearTimeout(copyTimer.current);
  }, []);

  const shownText = cell.value === null ? null : pretty && formattedJson !== null ? formattedJson : cell.value;

  const copyValue = () => {
    if (shownText === null || !navigator.clipboard) {
      return;
    }
    void navigator.clipboard.writeText(shownText).then(() => {
      setCopied(true);
      clearTimeout(copyTimer.current);
      copyTimer.current = setTimeout(() => setCopied(false), 1500);
    });
  };

  return (
    <aside
      aria-label="Cell value inspector"
      tabIndex={-1}
      onKeyDown={(event) => {
        if (event.key === "Escape") {
          event.preventDefault();
          onClose();
        }
      }}
      className="flex h-full min-h-0 min-w-0 flex-col bg-card outline-none"
    >
      <div className="flex shrink-0 items-center gap-2 border-b border-divider bg-muted px-3 py-2">
        <div className="min-w-0 flex-1">
          <div className="truncate font-mono text-xs font-semibold text-foreground" title={cell.column.name}>
            {cell.column.name}
          </div>
          <div className="truncate font-mono text-[11px] text-muted-foreground">
            Row {cell.rowNumber.toLocaleString()} · {cell.column.typeLabel}
            {cell.value !== null ? ` · ${cell.value.length.toLocaleString()} chars` : ""}
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-1.5">
          {formattedJson !== null ? (
            <Button variant="outline" size="xs" onClick={() => setPretty((current) => !current)}>
              {pretty ? "Raw" : "Pretty"}
            </Button>
          ) : null}
          {shownText !== null ? (
            <Button variant="outline" size="xs" onClick={copyValue}>
              {copied ? <Check size={11} /> : <Copy size={11} />}
              {copied ? "Copied" : "Copy"}
            </Button>
          ) : null}
          <Button variant="ghost" size="icon-xs" aria-label="Close cell inspector" onClick={onClose}>
            <X className="size-3.5" />
          </Button>
        </div>
      </div>

      <div className="min-h-0 flex-1 overflow-auto p-3.5">
        {shownText === null ? (
          <p className="m-0 font-mono text-xs italic text-muted-foreground">null</p>
        ) : (
          <pre className="m-0 font-mono text-xs leading-relaxed text-foreground whitespace-pre-wrap break-words select-text">
            {shownText}
          </pre>
        )}
      </div>
    </aside>
  );
}
