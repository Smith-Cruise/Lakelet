import { useCallback, useLayoutEffect, useMemo, useRef, useState } from "react";
import { AgGridReact } from "ag-grid-react";
import {
  CellStyleModule,
  ClientSideRowModelModule,
  ModuleRegistry,
  RowApiModule,
  ValidationModule,
  themeQuartz,
  type CellClassParams,
  type CellDoubleClickedEvent,
  type CellFocusedEvent,
  type CellKeyDownEvent,
  type ColDef,
  type ICellRendererParams,
  type IRowNode,
  type ValueFormatterParams,
} from "ag-grid-community";
import { Maximize2 } from "lucide-react";
import { ColumnHeader } from "./ColumnHeader";
import type { InspectedCell } from "./CellInspector";
import type { ResultColumn, ResultSet, Row } from "../lib/result";
import { cn } from "../lib/utils";

// Only the features the grid actually uses, instead of AllCommunityModule:
// filters, editors, export, pagination and the rest stay out of the bundle.
// Sorting, column resizing and pinning live in the core every module pulls in.
// RowApiModule supports looking up displayed rows during keyboard navigation.
// Validation explains a missing module or a bad option in the console; it
// is only worth its weight while developing.
ModuleRegistry.registerModules([
  ClientSideRowModelModule,
  CellStyleModule,
  RowApiModule,
  ...(import.meta.env.DEV ? [ValidationModule] : []),
]);

/**
 * The grid reads the same tokens as the rest of the app. The look is a printed
 * data listing: every cell monospaced so digits line up down a column, the
 * header sitting a shade back from the rows over one full-strength rule, and
 * the finest possible lines between cells so the numbers carry the grid rather
 * than the borders.
 */
const gridTheme = themeQuartz.withParams({
  browserColorScheme: "inherit",
  backgroundColor: "var(--card)",
  foregroundColor: "var(--foreground)",
  borderColor: "var(--divider)",
  headerBackgroundColor: "var(--muted)",
  headerTextColor: "var(--muted-foreground)",
  headerFontWeight: 500,
  headerRowBorder: { style: "solid", width: 1, color: "var(--border)" },
  headerColumnBorder: { style: "solid", width: 1, color: "var(--divider)" },
  accentColor: "var(--ring)",
  headerColumnResizeHandleColor: "var(--divider)",
  columnBorder: { style: "solid", width: 1, color: "var(--divider)" },
  rowBorder: { style: "solid", width: 1, color: "var(--divider)" },
  oddRowBackgroundColor: "var(--card)",
  rowHoverColor: "var(--accent)",
  selectedRowBackgroundColor: "var(--accent)",
  fontFamily: "var(--font-mono)",
  fontSize: "12px",
  headerFontFamily: "var(--font-mono)",
  headerFontSize: "10.5px",
  cellHorizontalPadding: "11px",
  rowHeight: "31px",
  headerHeight: "36px",
  wrapperBorderRadius: "0px",
  wrapperBorder: false,
  borderRadius: "0px",
});

const SAMPLE_ROWS = 200;
const MIN_WIDTH = 160;
const MAX_WIDTH = 420;
const ROW_NUMBER_WIDTH = 52;
const MAX_MEASURED_CODEPOINTS = 240;
/** Threshold in estimated pixels above which a cell shows an inline inspect trigger on hover/focus. */
const EXPAND_TRIGGER_PX = 140;
/** What a NULL cell shows; an empty string stays empty, so the two never look alike. */
const NULL_TEXT = "null";

let nextResultId = 1;
const resultIds = new WeakMap<ResultSet, number>();

/** Stable identity per ResultSet so new queries recreate columns while theme/inspector toggles do not. */
function getResultId(result: ResultSet): number {
  let id = resultIds.get(result);
  if (id === undefined) {
    id = nextResultId++;
    resultIds.set(result, id);
  }
  return id;
}

function singleLinePreview(value: string): string {
  return value.replace(/\s*\r?\n\s*/g, " ↵ ");
}

/**
 * Estimates horizontal pixel width in 12px monospace font, accounting for
 * double-width CJK / fullwidth glyphs and emojis alongside ASCII characters.
 */
function visualWidthPx(text: string, perAscii: number): number {
  let width = 0;
  let count = 0;
  for (const ch of text) {
    if (count >= MAX_MEASURED_CODEPOINTS) {
      break;
    }
    count += 1;
    const cp = ch.codePointAt(0) ?? 0;
    if (cp <= 0x7f) {
      width += perAscii;
    } else if (cp >= 0x1100 && (cp <= 0x115f || cp >= 0x2e80)) {
      width += 13;
    } else {
      width += 8;
    }
  }
  return width;
}

interface ColumnSizing {
  naturalWidth: number;
  clampedWidth: number;
  overflowPx: number;
}

/**
 * Estimates a column width from what it actually holds, instead of the grid's
 * flat 200px default. Deterministic and computed once per result, so there is
 * no measure-and-relayout flicker.
 */
function estimateColumnSizing(meta: ResultColumn, rows: Row[]): ColumnSizing {
  const perAscii = meta.kind === "numeric" ? 8 : 7.2;
  let longestPx = visualWidthPx(meta.name, 7.2) + 20;
  for (const row of rows.slice(0, SAMPLE_ROWS)) {
    const raw = row[meta.key];
    const preview = raw === null || raw === undefined ? NULL_TEXT : singleLinePreview(raw);
    const width = visualWidthPx(preview, perAscii);
    if (width > longestPx) {
      longestPx = width;
    }
  }
  const naturalWidth = Math.max(MIN_WIDTH, Math.round(longestPx + 32));
  const clampedWidth = Math.min(MAX_WIDTH, naturalWidth);
  return {
    naturalWidth,
    clampedWidth,
    overflowPx: Math.max(0, naturalWidth - MAX_WIDTH),
  };
}

/**
 * Orders numeric cells by value even though they are stored formatted. Whole
 * numbers compare as bigints so 64-bit extremes keep their order; anything
 * else (decimals, floats) goes through Number. Nulls sort last either way:
 * the grid hands them to a custom comparator rather than placing them itself.
 */
function compareNumeric(
  a: string | null,
  b: string | null,
  _nodeA: unknown,
  _nodeB: unknown,
  descending: boolean,
): number {
  if (a === null || b === null) {
    if (a === b) {
      return 0;
    }
    const nullLast = a === null ? 1 : -1;
    return descending ? -nullLast : nullLast;
  }
  if (/^-?\d+$/.test(a) && /^-?\d+$/.test(b)) {
    const x = BigInt(a);
    const y = BigInt(b);
    return x < y ? -1 : x > y ? 1 : 0;
  }
  // NaN sorts after every number so the comparator stays consistent.
  const x = Number(a);
  const y = Number(b);
  if (Number.isNaN(x) || Number.isNaN(y)) {
    return Number.isNaN(x) ? (Number.isNaN(y) ? 0 : 1) : -1;
  }
  return x < y ? -1 : x > y ? 1 : 0;
}

interface DataCellProps extends ICellRendererParams<Row, string | null> {
  meta: ResultColumn;
  onInspect: (cell: InspectedCell) => void;
}

function DataCell({ value, node, meta, onInspect }: DataCellProps) {
  if (value === null || value === undefined) {
    return <span>{NULL_TEXT}</span>;
  }
  const numeric = meta.kind === "numeric";
  const hasNewline = value.includes("\n") || value.includes("\r");
  const preview = hasNewline ? singleLinePreview(value) : value;
  const isLong = hasNewline || visualWidthPx(preview, numeric ? 8 : 7.2) > EXPAND_TRIGGER_PX;

  return (
    <div className="flex h-full w-full items-center">
      <span className={cn("min-w-0 flex-1 truncate", numeric && "text-right tabular-nums")}>
        {preview}
      </span>
      {isLong ? (
        <button
          type="button"
          tabIndex={-1}
          aria-label="Inspect cell value"
          title="Inspect full value"
          onClick={(event) => {
            event.stopPropagation();
            onInspect({
              colKey: meta.key,
              column: meta,
              rowNumber: (node.sourceRowIndex ?? 0) + 1,
              value,
            });
          }}
          className="lk-cell-expand ml-1.5 h-5 w-5 shrink-0 items-center justify-center border border-border bg-muted text-foreground shadow-[1px_1px_0_var(--border)] hover:bg-primary hover:text-primary-foreground"
        >
          <Maximize2 size={11} />
        </button>
      ) : null}
    </div>
  );
}

interface TableViewProps {
  result: ResultSet;
  inspectedCell: InspectedCell | null;
  onInspectCell: (cell: InspectedCell | null) => void;
}

export function TableView({ result, inspectedCell, onInspectCell }: TableViewProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const latestWidthRef = useRef<number>(0);
  const [measuredWidth, setMeasuredWidth] = useState<number | null>(null);

  const inspectorOpenRef = useRef(inspectedCell !== null);
  inspectorOpenRef.current = inspectedCell !== null;
  const onInspectRef = useRef(onInspectCell);
  onInspectRef.current = onInspectCell;

  useLayoutEffect(() => {
    const element = containerRef.current;
    if (!element) {
      return;
    }
    latestWidthRef.current = element.clientWidth;
    if (measuredWidth === null) {
      setMeasuredWidth(element.clientWidth);
    }
    const observer = new ResizeObserver((entries) => {
      const width = entries[0]?.contentRect.width;
      if (width && width > 0) {
        latestWidthRef.current = width;
      }
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, [measuredWidth]);

  const columnByKey = useMemo(
    () => new Map(result.columns.map((column) => [column.key, column])),
    [result],
  );

  const buildInspectedCell = useCallback(
    (colId: string | undefined, rowNode: IRowNode<Row> | undefined): InspectedCell | null => {
      if (!colId || colId === "__row" || !rowNode?.data) {
        return null;
      }
      const column = columnByKey.get(colId);
      if (!column) {
        return null;
      }
      return {
        colKey: colId,
        column,
        rowNumber: (rowNode.sourceRowIndex ?? 0) + 1,
        value: rowNode.data[colId] ?? null,
      };
    },
    [columnByKey],
  );

  const inspectFromCell = useCallback((cell: InspectedCell) => {
    onInspectRef.current(cell);
  }, []);

  const columns = useMemo<ColDef[]>(() => {
    const sizings = result.columns.map((meta) => estimateColumnSizing(meta, result.rows));
    const totalClamped = sizings.reduce((sum, item) => sum + item.clampedWidth, 0);
    const widthForResult = latestWidthRef.current || measuredWidth || 0;
    const available = Math.max(0, widthForResult - ROW_NUMBER_WIDTH - 16);
    const flexOverflow = totalClamped < available && sizings.some((item) => item.overflowPx > 0);

    return [
      // A plain pinned column rather than the grid's own row numbers, which
      // the community build does not render. It shows the row's position in
      // the result, not on screen, so sorting never renumbers it and the
      // number matches the CSV line.
      {
        colId: "__row",
        headerName: "",
        pinned: "left",
        width: ROW_NUMBER_WIDTH,
        sortable: false,
        resizable: false,
        suppressMovable: true,
        cellClass: "text-right text-[11px] text-muted-foreground",
        valueGetter: (params) => (params.node?.sourceRowIndex ?? 0) + 1,
      },
      // `field` is the row key, which is positional; `headerName` is the
      // label, which may repeat across columns.
      ...result.columns.map((meta, index): ColDef => {
        const sizing = sizings[index];
        const useFlex = flexOverflow && sizing.overflowPx > 0;
        return {
          colId: meta.key,
          field: meta.key,
          headerName: meta.name,
          ...(useFlex
            ? { initialFlex: Math.max(1, Math.round(sizing.overflowPx / 100)) }
            : { initialWidth: sizing.clampedWidth }),
          minWidth: MIN_WIDTH,
          headerComponent: ColumnHeader,
          headerComponentParams: { meta },
          cellRenderer: DataCell,
          cellRendererParams: { meta, onInspect: inspectFromCell },
          valueFormatter: (params: ValueFormatterParams<Row, string | null>) =>
            params.value ?? NULL_TEXT,
          cellClass: meta.kind === "numeric" ? "text-right tabular-nums" : undefined,
          comparator: meta.kind === "numeric" ? compareNumeric : undefined,
          cellClassRules: { "lk-null": (params: CellClassParams<Row>) => params.value === null },
        };
      }),
    ];
  }, [result, measuredWidth, inspectFromCell]);

  const onCellDoubleClicked = useCallback(
    (event: CellDoubleClickedEvent<Row>) => {
      const cell = buildInspectedCell(event.column.getColId(), event.node);
      if (cell) {
        onInspectRef.current(cell);
      }
    },
    [buildInspectedCell],
  );

  const onCellFocused = useCallback(
    (event: CellFocusedEvent<Row>) => {
      if (!inspectorOpenRef.current || event.rowIndex === null) {
        return;
      }
      const colId = typeof event.column === "string" ? event.column : event.column?.getColId();
      const rowNode = event.api.getDisplayedRowAtIndex(event.rowIndex);
      const cell = buildInspectedCell(colId, rowNode);
      if (cell) {
        onInspectRef.current(cell);
      }
    },
    [buildInspectedCell],
  );

  const onCellKeyDown = useCallback(
    (event: CellKeyDownEvent<Row>) => {
      const ke = event.event as KeyboardEvent | null;
      if (!ke) {
        return;
      }
      if (ke.key === "Escape" && inspectorOpenRef.current) {
        ke.preventDefault();
        onInspectRef.current(null);
        return;
      }
      const cell = buildInspectedCell(event.column.getColId(), event.node);
      if (!cell) {
        return;
      }
      if (ke.key === "Enter") {
        ke.preventDefault();
        onInspectRef.current(cell);
        return;
      }
      if ((ke.metaKey || ke.ctrlKey) && ke.key.toLowerCase() === "c" && !ke.shiftKey && !ke.altKey) {
        if (!window.getSelection()?.toString() && cell.value !== null) {
          ke.preventDefault();
          void navigator.clipboard?.writeText(cell.value);
        }
      }
    },
    [buildInspectedCell],
  );

  return (
    <div ref={containerRef} className="h-full w-full">
      {measuredWidth !== null ? (
        <AgGridReact
          key={getResultId(result)}
          theme={gridTheme}
          rowData={result.rows}
          columnDefs={columns}
          overlayComponentParams={{ noRows: { overlayText: "No rows returned" } }}
          defaultColDef={{ resizable: true, sortable: true }}
          onCellDoubleClicked={onCellDoubleClicked}
          onCellFocused={onCellFocused}
          onCellKeyDown={onCellKeyDown}
        />
      ) : null}
    </div>
  );
}
