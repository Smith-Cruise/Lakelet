# Lakelet design language

Lakelet’s documentation and SQL console use the default light and dark themes from
[NeoBrutalism.com (formerly RetroUI)](https://neobrutalism.com/docs). Read this
guide before making visual changes in `docs/` or `web/`.

## Color and geometry

Use cream as the light page canvas and warm black as the dark canvas. Yellow
identifies the primary action, current page and selected tab. Use quiet surfaces
for reference tables, code and supporting text so that the next action stands out.

| CSS tokens | Light | Dark | Use |
| --- | --- | --- | --- |
| `--background` / `--foreground` | `#fff7e8` / `#000000` | `#1a1815` / `#f5f0e6` | Page and text |
| `--card` / `--card-foreground` | `#ffffff` / `#000000` | `#262320` / `#f5f0e6` | Cards, code and search panels |
| `--primary` / `--primary-foreground` | `#ffdc58` / `#000000` | `#ffdc58` / `#000000` | Primary action and selection |
| `--primary-hover` | `#ffd12e` | `#ffd12e` | Hovered primary action |
| `--secondary` / `--secondary-foreground` | `#000000` / `#ffffff` | `#3a352f` / `#f5f0e6` | Secondary filled surfaces |
| `--muted` / `--muted-foreground` | `#efe7d6` / `#6b6355` | `#2e2a24` / `#b3ac9e` | Table headings, gutters and supporting text |
| `--accent` / `--accent-foreground` | `#ffe7a3` / `#000000` | `#38342b` / `#f5f0e6` | Navigation hover and informational callouts |
| `--destructive` / `--destructive-foreground` | `#e63946` / `#ffffff` | `#ff6b6b` / `#1a1815` | Danger callouts |
| `--input` / `--ring` | `#ffffff` / `#000000` | `#262320` / `#ffdc58` | Input surface and keyboard focus |
| `--border` / `--radius` | `#000000` / `0` | `#000000` / `0` | Structural outlines and corners |

Use 2px solid outlines on controls, cards, code blocks and table frames. Use 1px
muted dividers inside dense tables and explorers. Hard shadows extend equally
right and down with zero blur. The docs use 2px on keycaps and selected tabs, 3px on
reading surfaces, 4px on action buttons and 6px on showcase frames.
[Official theme and type settings](https://neobrutalism.com/docs/installation)

## Type and brand

- Use **Archivo Black** at its native 400 weight for headings and the Lakelet
  wordmark, Button labels, Tabs triggers and Alert titles. Use **Space Grotesk**
  for prose and navigation.
- Use **JetBrains Mono** for SQL, shell commands, identifiers, results and CLI
  captures. Serve the fonts from `docs/src/assets/fonts/` and `web/src/assets/fonts/` with their licenses.
- Keep the three-cut lightning mark and the wordmark’s home link. The homepage
  illustration keeps its blue lake (`#4db8ff`). Its query window, labels and
  highlights follow the current theme.

## Components and interaction

- Primary buttons have yellow fill, black text and a 4px shadow at rest. On a
  fine-pointer hover, move 2px left and up, deepen the yellow and extend the
  shadow to 6px. On press, move 4px right and down and remove the shadow.
  Secondary actions can use the same geometry on a neutral surface.
  [Button](https://neobrutalism.com/docs/components/button)
- Give keyboard focus a visible 2px ring. With reduced motion enabled, keep
  the control in place with its resting shadow and change its fill for feedback.
- Give the active page and tab a yellow fill, black label and visible outline.
  Preserve keyboard tab selection, underlines on prose links, text and symbols
  for compatibility states, and a dedicated copy control beside scrollable code.
  [Tabs](https://neobrutalism.com/docs/components/tabs)

## Platform use

### Documentation

Zensical renders the Markdown, navigation and search. Implement the component
styles in plain CSS. Map the semantic tokens to Zensical’s theme variables in
`docs/src/stylesheets/extra.css`, including the RGB channels consumed by the
search dialog. The native `default` and `slate` palettes follow the initial
system preference and persist the reader’s manual selection.

Use the registry’s small Button size for the demo toolbar and the search
trigger (14px type, 20px line height, 4px vertical and 12px horizontal padding).
Pair the search trigger with a small icon button and a 20px Kbd. Keep button
labels and shadows fully opaque on hover and focus.

Keep the shared header grid at 58.4rem across instant navigation. The homepage
bands can span the viewport. The Console demo preserves its desktop proportions
and preloaded SQL results. The matrix and Console scroll inside their own
containers on a phone. Keep CLI captures at 12px with a line height of 1 so the
box drawing characters join. Bind demo interactions through the existing
delegated handlers so navigation between pages preserves them.

Run `zensical build --clean --strict` in `docs/`. Check Home and Getting Started
at 1440 × 900 and 390 × 844 in both themes. Check a warning on Delta Lake and
wide tables and code on CREATE TABLE. Exercise search, navigation, theme
persistence, keyboard focus, copy controls and both demos.

### Web SQL console

Use the [official Radix registry](https://neobrutalism.com/docs/installation)
for buttons, tabs, menus, inputs, tooltips, alerts and shortcut labels. Keep
their default spacing in the toolbars. The working console is the visual
reference for the documentation demo.

Keep the resizable explorer, SQL editor and result grid in a workspace at
least 960px wide. Use the same semantic colors in Tailwind, CodeMirror and
AG Grid. Preserve tab history, grid sorting and panel sizes when switching
themes. The console follows the system theme until the reader chooses one
in the header. The production bundle includes the three documentation fonts
and their OFL license so the console works offline.
