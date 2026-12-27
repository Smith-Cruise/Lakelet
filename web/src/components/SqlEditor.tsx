import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import { EditorState, Prec } from "@codemirror/state";
import {
  EditorView,
  drawSelection,
  highlightActiveLine,
  highlightActiveLineGutter,
  keymap,
  lineNumbers,
} from "@codemirror/view";
import { defaultKeymap, history, historyKeymap, indentWithTab } from "@codemirror/commands";
import { autocompletion, completionKeymap } from "@codemirror/autocomplete";
import { MySQL, sql } from "@codemirror/lang-sql";
import { LoaderCircle, Play, Plus, X } from "lucide-react";
import { Button } from "./ui/button";
import { Input } from "./ui/input";
import { Kbd } from "./ui/kbd";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "./ui/tabs";
import { ScopePicker } from "./ScopePicker";
import { sqlKeywords } from "../editor/keywords";
import { runGutter, runShortcut, runStatements } from "../editor/runMarks";
import { editorTheme, sqlHighlight } from "../editor/theme";
import { cn } from "../lib/utils";
import { useApp, type EditorTab } from "../store";

interface Props {
  tab: EditorTab;
  running: boolean;
  onRun: (statements: string[]) => void;
}

export function SqlEditor({ tab: active, running, onRun }: Props) {
  const { tabs, activeTabId, setActiveTab, addTab, closeTab, renameTab, updateSql } = useApp();
  const [renameDraft, setRenameDraft] = useState<{ id: string; name: string } | null>(null);
  const host = useRef<HTMLDivElement>(null);
  const activeTrigger = useRef<HTMLButtonElement>(null);
  const view = useRef<EditorView | null>(null);
  // One EditorState per tab, so each keeps its own undo history and cursor.
  const states = useRef(new Map<string, EditorState>());
  const shownIdRef = useRef<string | null>(null);
  // Refs so the editor, created once, always sees the current tab and handler.
  const runRef = useRef(onRun);
  runRef.current = onRun;
  const activeIdRef = useRef(active.id);
  activeIdRef.current = active.id;
  const makeStateRef = useRef<(doc: string) => EditorState>(() => EditorState.create({ doc: "" }));

  const runCurrent = () => {
    const editor = view.current;
    if (!editor) {
      return;
    }
    const statements = runStatements(editor.state);
    if (statements.length > 0) {
      runRef.current(statements);
    }
  };

  useEffect(() => {
    if (!host.current) {
      return;
    }
    const extensions = [
      lineNumbers(),
      runGutter,
      highlightActiveLineGutter(),
      highlightActiveLine(),
      history(),
      drawSelection(),
      sql({ dialect: MySQL }),
      autocompletion({
        override: [sqlKeywords],
        activateOnTyping: true,
        icons: false,
        maxRenderedOptions: 12,
      }),
      editorTheme,
      sqlHighlight,
      Prec.highest(
        keymap.of([
          {
            key: "Mod-Enter",
            run: () => {
              runCurrent();
              return true;
            },
          },
        ]),
      ),
      keymap.of([...completionKeymap, ...defaultKeymap, ...historyKeymap, indentWithTab]),
      EditorView.updateListener.of((update) => {
        if (update.docChanged) {
          updateSql(activeIdRef.current, update.state.doc.toString());
        }
      }),
    ];
    const makeState = (doc: string) => EditorState.create({ doc, extensions });
    const initial = useApp.getState().tabs.find((tab) => tab.id === activeIdRef.current);
    const editor = new EditorView({
      parent: host.current,
      state: makeState(initial?.sql ?? ""),
    });
    states.current.set(activeIdRef.current, editor.state);
    shownIdRef.current = activeIdRef.current;
    makeStateRef.current = makeState;
    view.current = editor;
    return () => {
      editor.destroy();
      view.current = null;
    };
    // Mount once; tab changes are applied by the effect below.
  }, []);

  // Switching tabs swaps the whole editor state: the leaving tab's state is
  // parked (undo history, selection and all) and the entering tab's restored
  // or created. A store change to the shown tab's SQL from outside (the
  // explorer's template) is applied as an edit; the listener above echoes the
  // same text back into the store, which is a no-op.
  useEffect(() => {
    const editor = view.current;
    if (!editor) {
      return;
    }
    if (shownIdRef.current !== active.id) {
      if (shownIdRef.current !== null) {
        states.current.set(shownIdRef.current, editor.state);
      }
      const live = useApp.getState().tabs.map((tab) => tab.id);
      for (const id of states.current.keys()) {
        if (!live.includes(id)) {
          states.current.delete(id);
        }
      }
      editor.setState(states.current.get(active.id) ?? makeStateRef.current(active.sql));
      shownIdRef.current = active.id;
    }
    const current = editor.state.doc.toString();
    if (current !== active.sql) {
      editor.dispatch({
        changes: { from: 0, to: current.length, insert: active.sql },
        selection: { anchor: active.sql.length },
      });
    }
  }, [active.id, active.sql]);

  useEffect(() => {
    activeTrigger.current?.scrollIntoView({ block: "nearest", inline: "nearest" });
  }, [activeTabId]);

  function handleNameKey(event: KeyboardEvent<HTMLInputElement>) {
    if (event.nativeEvent.isComposing || (event.key !== "Enter" && event.key !== "Escape")) return;
    event.preventDefault();
    if (event.key === "Escape") event.currentTarget.value = event.currentTarget.defaultValue;
    // Returning focus ends the edit through the same blur handler as a click outside.
    activeTrigger.current?.focus();
  }

  return (
    <Tabs value={activeTabId} onValueChange={setActiveTab} className="flex h-full min-h-0 flex-col gap-0 bg-card">
      <div className="flex shrink-0 items-center gap-3 border-b border-divider bg-background px-4 py-2.5">
        <div className="min-w-0 overflow-x-auto p-1 [scrollbar-width:thin]">
          <TabsList aria-label="Open queries" className="gap-1.5">
            {tabs.map((tab) => (
              <div key={tab.id} data-slot="tab-item" className="relative flex h-full shrink-0 items-center">
                <TabsTrigger
                  value={tab.id}
                  ref={tab.id === activeTabId ? activeTrigger : undefined}
                  className={tabs.length > 1 ? "pr-7" : undefined}
                  title={`${tab.name} — Double-click to rename`}
                  aria-label={tab.name}
                  aria-keyshortcuts="F2"
                  onDoubleClick={() => setRenameDraft({ id: tab.id, name: tab.name })}
                  onKeyDown={(event) => {
                    if (event.key === "F2") {
                      event.preventDefault();
                      setRenameDraft({ id: tab.id, name: tab.name });
                    }
                  }}
                >
                  <span className="max-w-64 truncate">
                    {renameDraft?.id === tab.id ? renameDraft.name.trim() || tab.name : tab.name}
                  </span>
                </TabsTrigger>
                {tabs.length > 1 && renameDraft?.id !== tab.id && (
                  <button
                    type="button"
                    aria-label={`Close ${tab.name}`}
                    onClick={() => closeTab(tab.id)}
                    className={cn(
                      "absolute top-1/2 right-1.5 inline-flex size-4 -translate-y-1/2 items-center justify-center transition-colors focus-visible:outline-2 focus-visible:-outline-offset-2",
                      tab.id === activeTabId
                        ? "text-primary-foreground/70 hover:bg-black/12 hover:text-primary-foreground focus-visible:outline-primary-foreground"
                        : "text-foreground/55 hover:bg-accent hover:text-foreground focus-visible:outline-ring",
                    )}
                  >
                    <X className="size-3" />
                  </button>
                )}
                {renameDraft?.id === tab.id && (
                  <Input
                    autoFocus
                    aria-label="Query tab name"
                    className="absolute inset-0 h-full text-foreground shadow-none focus-visible:-outline-offset-2"
                    defaultValue={tab.name}
                    onFocus={(event) => event.currentTarget.select()}
                    onChange={(event) => setRenameDraft({ id: tab.id, name: event.currentTarget.value })}
                    onKeyDown={handleNameKey}
                    onBlur={(event) => {
                      const name = event.currentTarget.value.trim();
                      if (name && name !== tab.name) renameTab(tab.id, name);
                      setRenameDraft(null);
                    }}
                  />
                )}
              </div>
            ))}
          </TabsList>
        </div>
        <Button variant="outline" size="icon" aria-label="New query tab" onClick={addTab}><Plus /></Button>
      </div>

      <TabsContent forceMount value={active.id} className="flex min-h-0 flex-col">
        <div className="flex shrink-0 items-center justify-between gap-4 border-b border-divider px-4 py-3">
          <ScopePicker tab={active} />
          <Button onClick={runCurrent} disabled={running} className="shrink-0">
            {running ? <LoaderCircle className="animate-spin" /> : <Play fill="currentColor" />}
            {running ? "Running" : "Run"}
            <Kbd className="border-black/30 bg-transparent text-current shadow-none">{runShortcut}</Kbd>
          </Button>
        </div>
        <div ref={host} className="min-h-0 flex-1 overflow-hidden" />
      </TabsContent>
    </Tabs>
  );
}
