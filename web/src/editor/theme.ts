import { HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { EditorView } from "@codemirror/view";
import { tags } from "@lezer/highlight";

const MONO = "var(--font-mono)";

/** Colours come straight from the page's CSS variables, so the editor needs no
 * palette of its own. */
export const editorTheme = EditorView.theme({
  "&": {
    height: "100%",
    background: "var(--card)",
    color: "var(--foreground)",
    fontSize: "13px",
  },
  "&.cm-focused": { outline: "none" },
  ".cm-scroller": { fontFamily: MONO, lineHeight: "22px" },
  ".cm-content": { padding: "12px 0", caretColor: "var(--foreground)" },
  ".cm-line": { padding: "0 12px 0 6px" },

  ".cm-gutters": {
    background: "var(--muted)",
    color: "var(--muted-foreground)",
    border: "none",
    paddingLeft: "10px",
  },
  ".cm-lineNumbers .cm-gutterElement": { minWidth: "26px", padding: "0 4px 0 0" },
  ".cm-activeLineGutter": { background: "transparent", color: "var(--muted-foreground)" },
  ".cm-activeLine": { background: "color-mix(in srgb, var(--muted) 55%, transparent)" },

  ".cm-cursor, .cm-dropCursor": { borderLeftColor: "var(--foreground)", borderLeftWidth: "2px" },
  "&.cm-focused > .cm-scroller > .cm-selectionLayer .cm-selectionBackground, .cm-selectionBackground":
    { background: "color-mix(in srgb, var(--primary) 45%, transparent)" },
  ".cm-selectionMatch": { background: "color-mix(in srgb, var(--primary) 22%, transparent)" },

  // Completion list, styled as one of the page's cards.
  ".cm-tooltip": { border: "none", background: "transparent" },
  ".cm-tooltip.cm-tooltip-autocomplete": {
    background: "var(--card)",
    border: "2px solid var(--border)",
    borderRadius: "0",
    boxShadow: "4px 4px 0 var(--border)",
    padding: "4px",
    overflow: "hidden",
  },
  ".cm-tooltip.cm-tooltip-autocomplete > ul": {
    fontFamily: MONO,
    fontSize: "13px",
    maxHeight: "268px",
    minWidth: "180px",
  },
  ".cm-tooltip.cm-tooltip-autocomplete > ul > li": {
    height: "26px",
    lineHeight: "26px",
    padding: "0 10px",
    borderRadius: "0",
    color: "var(--foreground)",
  },
  ".cm-tooltip.cm-tooltip-autocomplete > ul > li[aria-selected]": {
    background: "var(--primary)",
    color: "var(--primary-foreground)",
  },
  ".cm-completionMatchedText": {
    color: "inherit",
    fontWeight: "700",
    textDecoration: "none",
  },
  ".cm-completionDetail": { color: "var(--muted-foreground)", fontStyle: "normal", marginLeft: "8px" },
  "li[aria-selected] .cm-completionDetail": { color: "inherit" },
});

/** The same four syntax colours the rest of the app defines. They stay low in
 * chroma on purpose, so the query stays easy to read. */
export const sqlHighlight = syntaxHighlighting(
  HighlightStyle.define([
    { tag: [tags.keyword, tags.operatorKeyword, tags.typeName], color: "var(--syntax-keyword)" },
    { tag: [tags.string, tags.special(tags.string)], color: "var(--syntax-string)" },
    { tag: [tags.number, tags.integer, tags.float], color: "var(--syntax-number)" },
    {
      tag: [tags.comment, tags.lineComment, tags.blockComment],
      color: "var(--muted-foreground)",
      fontStyle: "italic",
    },
  ]),
);
