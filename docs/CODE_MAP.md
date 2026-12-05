# ALBIS Code Map

This document is a practical navigation guide for contributors.

Related docs: [Developer Guide](DEVELOPER_GUIDE.md) · [Architecture](ARCHITECTURE.md) · [API Contracts](API_CONTRACTS.md)

## Core Entry Points

- `backend/app.py`:
  - FastAPI app bootstrap and middleware.
  - Runtime config/path wiring.
  - Dependency wiring into route modules and services.
- `backend/api_models.py`:
  - Pydantic request/response contracts for the HTTP API.
- `backend/config.py`:
  - Config discovery, parsing, normalization, and typed getters.
- `frontend/app.js`:
  - Frontend composition root and bootstrap wiring.
- `frontend/index.html`:
  - UI structure and mount points referenced by `app.js`.
- `frontend/style.css` + `frontend/styles/NN-area.css`:
  - Styling and responsive layout. `style.css` holds the tokens in `:root`, the fonts and the base rules; `styles/` one file per area, linked from `index.html` in the order of their numbers, which is the cascade. See [UI Guide](UI_GUIDE.md#where-a-style-goes). `frontend/tests/style_guard.test.js` keeps every file on the tokens.

## Frontend Module Map

- `frontend/modules/app_binding_contexts.js`:
  - Factory helpers for element/callback context objects used by binding bootstraps and file-browser bootstrap.
- `frontend/modules/main_ui_bindings_bootstrap.js`:
  - Main menu/chrome/data-control binding orchestration.
- `frontend/modules/post_file_picker_bindings.js`:
  - Post-picker interaction binding orchestration (viewer, ROI, viewport, histogram drag, overview, window).
- `frontend/modules/file_data_pipeline_controller.js`:
  - File, dataset, and frame loading pipeline.
- `frontend/modules/dataset_list_utils.js`:
  - Pure: splits the backend's dataset list into data and detector calibration (flatfield, masks, tables) and orders each, for the Data tab's Dataset list.
- `frontend/modules/file_session_controller.js`:
  - Session teardown and frame application flow.
- `frontend/modules/frame_playback_controller.js`:
  - Frame status, controls, request queueing, and playback timing.
- `frontend/modules/frame_sum_controller.js` + `frontend/modules/frame_sum_utils.js`:
  - The toolbar's Sum control (several consecutive frames shown as one): its state, the step that follows it, the footer pill; the window, query and labels as pure helpers.
- `frontend/modules/frame_metadata_controller.js`:
  - Autoload folders/files/metadata fetch orchestration.
- `frontend/modules/render_engine_controller.js` + `frontend/modules/intensity_scale_utils.js`:
  - WebGL/CPU renderer setup and intensity/statistics utility stack.
- `frontend/modules/overview_viewport_controller.js` + `frontend/modules/viewport_math.js`:
  - Pan/zoom/touch/overview interaction model and viewport transforms. The view
    is an image-space centre plus a zoom; `viewport_math.js` holds the pure
    per-axis arithmetic (pan limits, zoom about a point, fit).
- `frontend/modules/roi_stats_controller.js` + `frontend/modules/roi_interaction_controller.js`:
  - ROI wiring/orchestration and ROI interaction overlay editing.
- `frontend/modules/roi_plot_controller.js` + `frontend/modules/roi_profile_utils.js`:
  - The ROI plots (axis limits, log scale, histogram bins, hover tooltip, drawing), and the readouts' millimetre formatting, calibration check and profile peak finder.
- `frontend/modules/roi_stats_engine.js` + `frontend/modules/roi_plot_renderer.js` + `frontend/modules/roi_csv_export.js`:
  - Pure ROI compute helpers, ROI plot rendering, and CSV payload generation.
- `frontend/modules/roi_histogram_engine.js`:
  - The ROI histogram's bins: whole-number widths for whole-number data, binned from the level bands' table of counts, the range the plot opens on (without the far 0.1 % tails), and the pixels a view leaves out.
- `frontend/modules/roi_surface_controller.js` + `frontend/modules/roi_surface_engine.js` + `frontend/modules/roi_surface_renderer.js`:
  - The box ROI's 3D view: the card (built in JS, created by `roi_stats_controller.js`), its pure grid, mesh and camera maths (blocks of the highest pixel for large boxes), and the WebGL2 drawing.
- `frontend/modules/roi_surface_view.js`:
  - The 3D view's canvas, shared by the card and the 3D window: camera, mouse and keys, drawing a grid with its colours, and the stored Wire mesh / Log height.
- `frontend/surface.html` + `frontend/modules/surface_window.js` + `frontend/modules/surface_window_link.js` + `frontend/modules/surface_window_utils.js`:
  - The 3D view in a window of its own: the page, the main window's end of the link (opens the window, sends it the grid and colours over a BroadcastChannel), and the pure message format with its checks.
- `frontend/modules/roi_plot_png_utils.js`:
  - One ROI plot as a PNG: its file name, the caption saying what it was measured on, and the picture with title and caption above the plot (saved by `roi_plot_controller.js`).
- `frontend/modules/plot_tick_utils.js`:
  - Axis ticks at round numbers for the ROI plots: linear, log, and the non-linear d/Q axis above a profile.
- `frontend/modules/level_bands_utils.js` + `frontend/modules/level_bands_controller.js`:
  - The statistics' Below BG / BG to FG / Above FG rows: the counted pixels prepared once per frame or ROI (running totals for integer data, the values for float), counted against each BG/FG, and deferred on large frames until the levels or the frame settle.
- `frontend/modules/file_type_utils.js`:
  - Shared HDF5/header/series capability checks used across controllers.
- `frontend/modules/overlay_render_controller.js` + `frontend/modules/histogram_render_controller.js`:
  - Overlay and histogram drawing/scheduling.
- `frontend/modules/theme.js` + `frontend/modules/theme_utils.js` + `frontend/modules/plot_theme.js`:
  - The light and dark theme: the preference (`ui.theme`) resolved against the system setting (pure), applied as `data-theme` on `<html>` with an `albis:themechange` event, and the canvas plots' colours read from the `--plot-*` tokens.
- `frontend/modules/histogram_label_layout.js`:
  - Where the histogram's BG and FG captions go, so they never cover each other (pure).
- `frontend/modules/autoload_mode_controller.js`, `autoload_orchestration_controller.js`, `autoload_settings_controller.js`, `autoload_status_controller.js`:
  - Autoload: the file-watch and SIMPLON runtime, the start/stop/tick state machine, settings persistence and UI sync, and the status/meta labels.
- `frontend/modules/data_source_utils.js`:
  - What the Data Source section's header says about the chosen source, and which address a live source still needs before it can start (pure).
- `frontend/modules/file_browser.js` + `frontend/modules/file_browser_renderer.js` + `frontend/modules/file_browser_bindings.js` + `frontend/modules/file_browser_utils.js`:
  - File browser modal: state, browse requests and selection; the breadcrumb, folder and file lists (List and Details view); the modal's listeners and keyboard navigation; and the pure helpers (extension filters, natural sort, path splitting, local series grouping, size formatting).
- `frontend/modules/flatfield.js` + `frontend/modules/flatfield_controller.js` + `backend/services/flatfield.py`:
  - Flatfield correction: frames divided by a flat (counts: × the flat's mean; transmission: 0–1); unusable flat pixels (masked, ≤0, type max, <5 % of the mean) and the frame's flagged pixels become NaN, filled by inpainting when on. "Use current image" saves the frame via `/api/flatfield/save` to `<data>/flatfields/`; exports take `flatfield` (a path) and `flatfield_scale`, writing float32 TIFF. The viewer's frame pipeline (raw → flatfield → inpaint) is `createInpaintView` in inpainting.js; the histogram and auto contrast follow the corrected frame (`refreshDisplayContrast`).
- `frontend/modules/inpainting.js` + `frontend/modules/inpainting_controller.js` + `backend/services/inpainting.py`:
  - Inpainting: gaps and defective (optionally saturated) pixels filled by interpolating across each gap from the median of the five nearest pixels on either side, along rows and columns weighted 1/span. The JS copy fills the frame on screen (once per frame, for the renderer, ROI statistics and PNG/GIF exports); the numpy copy fills TIFF/CBF exports (`inpaint` on `/api/export/data/start` and `/frame`). Both are held to `tests/fixtures/inpainting_cases.json`.
- `frontend/modules/quit_controller.js` + `backend/lifecycle.py` (`IdleWatch`):
  - File → Quit ALBIS (`POST /api/quit`, offered when `/api/health` reports `can_quit`: a launcher-started server on a loopback address) and the idle stop (`launcher.idle_shutdown_min`: a tab counts as open while it holds the `/api/presence` WebSocket, `modules/presence.js`, and every `/api/` request also counts). On macOS the launcher quits the app once its server thread ends, so a stopped ALBIS does not linger in the Dock. Both end the process through `shutdown_controller`, which the launcher registers.
- `frontend/modules/known_detectors.js` + `frontend/modules/detector_picker.js`:
  - The known-detectors list shared by the SIMPLON address fields (Detector tab, SIMPLON monitor): a client of `/api/known-detectors` that shows changes at once and takes the server's answer, the same rules for that instant view; and the dropdown under each field.
- `frontend/modules/detector_control_controller.js`:
  - The beta Detector tab: connect, state and buttons (Acquire, Single image, Live), pre-flight check, progress and result, Acquisition and Data output built from the detector's own descriptors, Commands, Advanced, Activity; command feedback and the status poll.
  - The controller itself connects, polls, sends commands, arms and triggers, and holds the panel's state; its parts read and write that state through one `ctx`: `detector_params_controller.js` (a row per setting, writing a value, the main view, frame and count time linked), `detector_outputs_controller.js` (Data output and the detector's files), `detector_advanced_controller.js` (Advanced, its groups and filter), `detector_commands_controller.js` (command feedback, recovery steps, Commands), `detector_state_controller.js` (state pill and line, buttons, pre-flight, progress, result, sensors) and `detector_quick_controller.js` (Snap and Continuous). Shared by them: `detector_control_utils.js` (pure: what a SIMPLON value means, how it is shown and checked), `detector_control_storage.js` (what is remembered per browser) and `detector_control_dom.js` (small element builders).
- `frontend/modules/pixel_mask_edit.js` + `frontend/modules/pixel_mask_edit_controller.js`:
  - Beta Edit on image: which pixels a brush stroke, box, polygon or circle covers, the user mask bit, undo history; the toolbar over the image, its pointer and key handling (ahead of panning while open) and the overlay of pixels changed by hand.
- `frontend/modules/pixel_paint_utils.js`:
  - Pure: tinting single image pixels into an overlay's RGBA buffer, and whether Find bad pixels rings what it found or, past 20,000, paints it.
- `frontend/modules/pixel_mask_controller.js`:
  - The beta Data → Pixel Mask section and its counterpart on the Detector tab: the data's own mask (or an edited copy of it, which `mask_cursor_controller.js` keeps in place across files and live frames until Discard edits), saving it, sending it to a detector after a confirmation that counts what changes, Restore of the backup, and opening a detector's mask as a file.
- `frontend/modules/pixel_mask_utils.js`:
  - The section's pure arithmetic and naming: counting a mask by reason (gap, defective, other), what replacing one mask with another changes, and the names masks are saved under.

### State, shared services and small helpers

- `frontend/modules/state.js`:
  - The state objects (`createAppState`, `createRoiState`, `createAnalysisState`); no logic.
- `frontend/modules/http.js`:
  - `fetchJSON` / `fetchJSONWithInit`, and `fetchResponse` for answers that are not one JSON document (bytes, headers, 204): every backend call should go through these, which turn a failure into a translated message.
- `frontend/modules/native_picker.js`:
  - `chooseNativePath`: the system's own file and folder dialogs via `/api/choose-file|folder` (204 a cancel, 409 no native dialog).
- `frontend/modules/app_elements.js`:
  - The elements `index.html` declares by id that `app.js` uses, looked up in one place (`queryAppElements`); see [decision 0005](decisions/0005-app-elements-table-and-stable-wrappers.md).
- `frontend/modules/format_utils.js`, `frontend/modules/typed_array_utils.js`:
  - Pure helpers: how values read in the interface (statistics, plot ticks, energies, inspector values, shortened paths), and frames as the backend sends them (dtype to typed array, shape header, float32 copy, median).
- `frontend/modules/i18n.js`:
  - `t()`, the language preference, and applying `data-i18n*` attributes.
- `frontend/modules/toast.js`, `frontend/modules/dialogs.js`, `frontend/modules/modal_manager.js`:
  - Toasts (`notify*`, with an optional detail line, one action button and a repeat count; placed above the viewer's footer), promise-based prompt and confirm dialogs in place of `window.prompt`/`confirm`, and the modal stack with its focus handling.
- `frontend/modules/section_badges.js`:
  - The summary chip and state badge beside a panel section's title. A text set here replaces the markup's start-up `data-i18n` key (a plain string drops it, `{ key, vars }` becomes the new key), so re-translating the page no longer puts the start-up text back.
- `frontend/modules/status_line.js`:
  - Pure helper: what the footer status pill shows for a message. A toned message goes to a toast only; the pill says Ready or Idle.
- `frontend/modules/frame_cache.js`, `frontend/modules/buffer_hash.js`, `frontend/modules/transient_frame_load_state.js`:
  - The bounded LRU cache of decoded frames, a hash for telling live frames apart, and the shared in-flight frame-load state.
- `frontend/modules/canvas_fonts.js`, `frontend/modules/range_fill.js`, `frontend/modules/number_stepper.js`, `frontend/modules/zoom_slider.js`, `frontend/modules/control_availability.js`:
  - Drawn-control helpers: the canvas font stack, the filled part of a slider track, the number field's up/down buttons, the logarithmic zoom slider scale, and marking a control unavailable while keeping its reason reachable.
- `frontend/modules/screen_zoom.js`:
  - The zoom as the user sees it, in screen pixels per image pixel: converting to and from the CSS zoom the viewport keeps, and snapping the image's position to whole screen pixels.
- `frontend/modules/client_log.js`:
  - The page's half of the log: entries queued and posted to `/api/client-log` one at a time; `client_logging_bindings.js` routes `console.warn`/`error` and uncaught errors to it.
- `frontend/modules/handoff_controller.js`:
  - Polls the handoff queue (`/api/handoff/v1/jobs/latest`) and opens the newest job's file; the last job handled is kept in localStorage.
- `frontend/modules/window_clone_controller.js`:
  - File → Duplicate Window, and what a new window does at boot: restore a duplicated window, or open the file ALBIS was launched with. What travels is `window_clone_state.js`.
- `frontend/modules/launch_target.js`, `frontend/modules/pointer_focus_release.js`:
  - The file ALBIS was launched to open (from the URL fragment), and returning focus after a pointer click so keyboard shortcuts keep working.

### Bootstrap, chrome and menus

- `frontend/modules/runtime_bootstrap.js`:
  - Initial UI defaults and the startup sequence.
- `frontend/modules/chrome_toolbar_controller.js`, `frontend/modules/chrome_bindings.js`, `frontend/modules/window_bindings.js`, `frontend/modules/client_logging_bindings.js`:
  - Toolbar, footer and idle-chrome state; their listeners; window-level listeners; global client-side error logging.
- `frontend/modules/menu_actions.js`, `frontend/modules/menu_bindings.js`, `frontend/modules/shortcut_handlers.js`:
  - The menu action dispatcher, menu and global listeners, and the keyboard shortcuts.
- `frontend/modules/command_palette.js`, `frontend/modules/command_palette_commands.js`, `frontend/modules/command_palette_utils.js`, `frontend/modules/command_availability.js`:
  - The command palette, its command list, its grouping, ranking and recent commands, and the one place that says whether a file command can run now (shared by the File menu, the palette and the shortcuts).
- `frontend/modules/panel_layout_controller.js`, `frontend/modules/panel_tab_bindings.js`, `frontend/modules/ui_panels.js`, `frontend/modules/analysis_tools.js`:
  - Side-panel layout, sections and mobile drag; tab and section listeners; the remembered tab; which optional Analysis tools a user hides.
- `frontend/modules/hover_tips.js`, `frontend/modules/hover_tip_utils.js`, `frontend/modules/info_tips.js`:
  - The hover tooltip (a control's name and shortcut, or why it is unavailable) and the "?" buttons that explain an option in place.
- `frontend/modules/settings_controller.js`, `frontend/modules/backend_status_controller.js`, `frontend/modules/backend_log_viewer_controller.js`, `frontend/modules/update_check_controller.js`, `frontend/modules/update_handoff_utils.js`, `frontend/modules/update_download_utils.js`:
  - The Settings dialog, the backend health and live badge, View Log, and the release check with what to do for each kind of install (Quit and Open Disk Image goes through the quit controller). `update_download_utils.js` decides what a download's status allows next: a retry, or the release page.

### Opening files and live sources

- `frontend/modules/file_open_flow.js`, `frontend/modules/upload_flow.js`, `frontend/modules/file_ingress_bindings.js`:
  - Opening a picked file, uploading one, and the file picker and drag-and-drop listeners.
- `frontend/modules/recent_files.js`, `frontend/modules/recent_files_controller.js`:
  - The store of recently opened files and the File → Open Recent submenu.
- `frontend/modules/data_controls_bindings.js`, `frontend/modules/threshold_playback_controller.js`, `frontend/modules/source_metadata_controller.js`:
  - Data-source and frame listeners, the threshold selector and playback controls, and parsing the source's metadata into the interface.
- `frontend/modules/autoload_controls.js`, `frontend/modules/live_series_watch.js`, `frontend/modules/live_history_controller.js`:
  - Autoload and live-source listeners, following a series that is still being written, and the ring buffer of recent live frames.
- `frontend/modules/remote_stream_controller.js`, `frontend/modules/jfjoch_bridge_controller.js`, `frontend/modules/jfjoch_probe_controller.js`, `frontend/modules/jfjoch_endpoint_utils.js`:
  - The Remote Stream and JUNGFRAUJOCH runtime, the JUNGFRAUJOCH bridge lifecycle, its Test button, and normalising the endpoint field.
- `frontend/modules/simplon_probe_controller.js`, `frontend/modules/simplon_url_utils.js`, `frontend/modules/simplon_diagnostics.js`:
  - The SIMPLON Test connection button, normalising the base URL, and wording for the backend's failure codes.
- `frontend/modules/inspector_panel_controller.js`, `frontend/modules/inspector_bindings.js`:
  - The HDF5 inspector tree, search and image header panel, and their listeners.
- `frontend/modules/clipboard_copy.js`:
  - `copyText`: the Clipboard API, or a selection where there is none (plain HTTP on a LAN); used by the footer's build info, the update command and the inspector's path.
- `frontend/modules/inspector_tree_nav_utils.js`:
  - Pure: what an arrow key, Home, End or Enter does in the inspector tree (the WAI-ARIA tree pattern).
- `frontend/modules/image_header_panel.js`:
  - The Image Header section (TIFF, CBF, EDF text headers); created by the inspector controller, which decides whether it or the HDF5 inspector shows.
- `frontend/modules/inspector_preview_renderer.js`:
  - The inspector's value preview: table or text, the JSON and CSV links, and Show in viewer.
- `frontend/modules/inspector_chart_utils.js`:
  - Pure: SVG path data for the inspector's line chart of a 1D array (a line, or a min/max band when points cover stretches), and which values the pointer is over.
- `frontend/modules/inspector_format_utils.js`:
  - Pure: what an inspector row shows beside its name (value and units, shape and dtype, link target) and its tooltip.

### Viewing, overlays and analysis

- `frontend/modules/viewport_bindings.js`, `frontend/modules/overview_bindings.js`, `frontend/modules/viewer_controls_bindings.js`, `frontend/modules/histogram_drag_bindings.js`, `frontend/modules/colorbar_window_bindings.js`:
  - Canvas gestures, the overview minimap, the viewer controls, dragging the histogram's limits, and the colour bar as a window/level control.
- `frontend/modules/magnifier_controller.js`:
  - The magnifier lens, drawn from the data rather than the screen.
- `frontend/modules/mask_colors.js`, `frontend/modules/mask_legend.js`, `frontend/modules/pixel_mask_find.js`:
  - Mask colours chosen to stay distinct from the colour map, the chips under the colour bar that show and change them, and finding hot, dead and cold pixels in one image (beta).
- `frontend/modules/overlay_painters.js`:
  - Overlay drawing shared by the on-screen canvases and the GIF export.
- `frontend/modules/overlay_tone_utils.js`:
  - Whether the image's background is light or dark (colour map and Invert), and the ring and marker colours for a light one: same hues, heavier dark halos.
- `frontend/modules/analysis_overlay_controller.js`, `frontend/modules/analysis_controls_bindings.js`:
  - Rings and peak analysis, and the Analysis tab's listeners.
- `frontend/modules/peak_finder_utils.js`:
  - The limits of Peaks to find (1 to 2000, 1000 to start with) the bounded pool of strongest candidates the spot finder picks from, the local-background sums for the signal-to-noise test (direct windows, summed-area tables only for a busy frame) and the selection rules of the peak list (pure).
- `frontend/modules/minmax_finder_utils.js`, `frontend/modules/minmax_finder_controller.js`, `frontend/modules/minmax_finder_painter.js`:
  - Analysis → Min/Max Finder: the N highest or lowest pixels of the frame in one pass, with how many share the extreme value (pure, no spot tests), the section with its Max/Min/Both list, selection and CSV export, and the square markers drawn on the peak overlay.
- `frontend/modules/xds_run_utils.js`, `frontend/modules/xds_plot_utils.js`, `frontend/modules/xds_controller.js`, `frontend/modules/xds_facts.js`, `frontend/modules/xds_reflection_painter.js`, `frontend/modules/xds_frame_plot.js`, `frontend/modules/xds_plot_export.js`, `frontend/modules/xds_stats_dialog.js`:
  - Analysis → XDS Results: each reflection's share of the frames on screen, whether a run fits the open data (detector, wavelength, template) and the per-image series, and the plot's layout and value range (pure); the section, its run kept across files, the XDS geometry as its own source, Find hkl and pinning; the run's facts; the diamonds and their labels on the image; the zoomable per-image plot and its CSV and PNG; the Statistics dialog.
- `frontend/modules/detector_tilt_utils.js`:
  - A detector on a 2θ arm built from the flat geometry fields plus the arm's angle and direction (pure).
- `frontend/modules/detector_tilt_controls.js`:
  - The Detector 2θ row of Data → Detector Geometry, made after the beam-centre field.
- `frontend/modules/ring_geometry_utils.js`, `frontend/modules/ring_list_controller.js`, `frontend/modules/resolution_ring_interaction_controller.js`:
  - Resolution ring geometry (including tilted and multi-panel detectors), the list of d-spacings with presets and the Reference menu, and dragging the beam centre and rings on the canvas.
- `frontend/modules/calibrant_data.js`, `frontend/modules/calibrant_utils.js`:
  - The reference materials' d-spacings and hkl, generated from pyFAI's calibrant library by `scripts/build_calibrant_data.py`, and which of their rings fall on the detector (pure).
- `frontend/modules/geometry_params.js`, `frontend/modules/geometry_params_controller.js`, `frontend/modules/geometry_override_utils.js`:
  - The detector geometry ALBIS calculates with (the data's values and the user's override), Data → Detector Geometry, and geometry-file scoping per file or series.
- `frontend/modules/roi_geometry_utils.js`, `frontend/modules/roi_controls_bindings.js`, `frontend/modules/roi_plot_bindings.js`:
  - ROI geometry in physical units (non-square pixels), the ROI controls' listeners, and the ROI plot's pan, zoom and resize.
- `frontend/modules/roi_plot_pan_utils.js`:
  - Where a pointer is on an ROI plot (data area, x-axis or y-axis strip) and how a drag, the wheel, a trackpad gesture or a Shift-drag box changes an axis range: clamped to the data, with a smallest zoom, on the log scale as drawn.
- `frontend/modules/roi_plot_view_history.js`:
  - The views each ROI plot has been through, for its Previous view button.
- `frontend/modules/roi_plot_view_utils.js`:
  - The x range an ROI plot draws (exactly the range asked for, not rounded to whole samples), the samples it needs, and the sample under the pointer for the tooltip.
- `frontend/modules/roi_axis_chip_utils.js`:
  - What a click on an ROI plot's Manual axes tag does: back to auto axes, remembering the manual limits, and back again.
- `frontend/modules/series_sum_controller.js`:
  - Analysis → Combine Frames, run as a background job.
- `frontend/modules/viewer_sync_controller.js`, `frontend/modules/viewer_sync_frame_utils.js`, `frontend/modules/window_clone_state.js`:
  - Linking viewport, contrast, ROI and frame between windows (the frame offset arithmetic in the `_utils` module), and what a duplicated window takes with it.

### Exports

- `frontend/modules/image_export.js`, `frontend/modules/image_export_controller.js`:
  - File → Export Image…: output sizes, the resolution stamp, and the dialog.
- `frontend/modules/export_splash_controller.js`:
  - The image as the viewer shows it, composed onto one canvas for the quick exports and the splash.
- `frontend/modules/animation_export_controller.js`, `frontend/modules/gif_encoder.js`:
  - The animated GIF export and a dependency-free GIF encoder.
- `frontend/modules/data_export_controller.js`, `frontend/modules/csv_export_utils.js`:
  - The data-format (TIFF/CBF/HDF5) export workflow, and the one CSV shape every CSV export uses.
- `frontend/modules/data_export_type_utils.js`:
  - Convert Dataset's data types: a live frame's dtype, bits per value, and what "Automatic" writes (mirrors the backend's `auto_float_type`).
- `frontend/modules/text_fit_utils.js`, `frontend/modules/field_text_fit.js`:
  - Long paths and file names shown by their end: a name cut in its middle to fit, a text field scrolled to its end, the whole text in the tooltip.

## Backend Route Modules

- `backend/routes/system.py`:
  - Health and settings endpoints (`/api/health`, `/api/settings`, logging helpers).
- `backend/routes/files.py`:
  - File/folder discovery, native pickers, browse, autoload latest, uploads.
- `backend/routes/frames.py`:
  - HDF5 frame binary endpoints (`/api/frame`, `/api/mask`) and metadata.
- `backend/routes/handoff.py`:
  - Handoff queue ingest and polling endpoints (`/api/handoff/v1/jobs*`).
- `backend/routes/hdf5.py`:
  - HDF5 inspector endpoints (`/api/datasets`, `/api/hdf5/tree|node|value|search|csv`).
- `backend/routes/analysis.py`:
  - Analysis and series-summing endpoints (`/api/analysis/*`).
- `backend/routes/stream.py`:
  - Single-image decoding, SIMPLON monitor/mask, remote stream ingest/latest/meta, JUNGFRAUJOCH preview controls.
- `backend/routes/known_detectors.py` + `backend/services/known_detectors.py`:
  - The shared known-detectors list (`/api/known-detectors`): one JSON file per server (`ui.known_detectors_file`, default `~/.config/albis/known_detectors.json`), changed one request at a time under a lock with atomic writes, merging the lists earlier versions kept in the browser.
- `backend/routes/xds.py` + `backend/services/xds_run.py`, `backend/services/xds_files.py`, `backend/services/xds_logs.py`:
  - XDS processing results (`/api/xds/*`): a run's summary, its reflections per frame and Find hkl; the readers of XPARM.XDS, XDS.INP, XDS_ASCII.HKL and the .LP logs, and XDS's pixel convention. `/api/image/geometry` uses them for an XDS geometry file.
- `backend/routes/detector_control.py`:
  - Beta Detector tab endpoints (`/api/detector/*`): describe, status, config writes, commands, files and series fetch; 404 unless `ui.detector_control` is on.
- `backend/routes/pixel_mask.py` + `backend/services/pixel_mask.py`:
  - Beta pixel masks (`/api/pixel-mask/*`): read a mask from an HDF5 file or TIFF, encode one as HDF5 or TIFF to download, read a detector's mask over SIMPLON, copy it to an HDF5 file in `masks/`, and replace it with a backup in `masks/backups/` and a read-back check; 404 unless `ui.pixel_mask` is on (and `ui.detector_control` for the detector).

- `backend/routes/data_export.py` + `backend/services/data_export.py`:
  - Data-format exports as background jobs (`/api/export/data/start|frame|status|cancel`) and saving a flatfield (`/api/flatfield/save`).
- `backend/services/data_export_names.py`, `backend/services/data_export_frames.py`, `backend/services/data_export_metadata.py`, `backend/services/data_export_live.py`:
  - Mixins of `DataExportService`, split out so none of them, nor the job runner left in `data_export.py`, passes 1,000 lines: the names of the files written (`<name>[_thr<n>]_<number>`, a free name), a frame as written (flatfield, inpainting, -1/-2 or unsigned markers, clipping), the header facts read from an HDF5 or single-image source, and frames the browser sends (live frames, flatfields).
- `backend/routes/binary_response_utils.py`:
  - Shared OpenAPI docs and headers for the endpoints that answer with binary frames.

## Backend Services

- `backend/services/hdf5_stack.py`:
  - HDF5 dataset discovery, metadata extraction, path resolution, frame extraction.
- `backend/services/dataset_kinds.py`:
  - Which datasets are pictures (`is_image_shaped`: no empty dimension, no N x 2 table) and which of those are `data` or `calibration` (flatfield, masks, count-rate table), for the Dataset list.
- `backend/services/nxmx_geometry.py`:
  - A tilted detector's panels from an NXmx file's transformation chain (a 2θ arm), with the pose the Detector Geometry fields are measured against.
- `backend/services/vds_dtype.py`:
  - The type a virtual dataset's frames are served as: its sources' integer type when that loses nothing (nexgen's int64 over uint32).
- `backend/services/hdf5_open.py`:
  - Opening HDF5 files for reading (plain, SWMR, unlocked) and reporting a lock failure or an undecodable file as a 422.
- `backend/services/hdf5_filters.py`:
  - The hdf5plugin compression filters the packaged app leaves out (lossy and niche ones), shared by `ALBIS.spec`, the SBOM and the import that keeps their absence from logging errors.
- `backend/services/library_warmup.py`:
  - Imports h5py, hdf5plugin, fabio and tifffile on a background thread at startup, so the first file opened does not wait for them.
- `backend/services/hdf5_walk_report.py`:
  - `WalkReport`: what a dataset walk skipped (missing or unreadable link targets, truncated and dead groups), logged once per walk.
- `backend/services/hdf5_inspect.py`:
  - One row of the inspector's tree and search listings: links, groups, datasets with a one-element value and its units, `string` for HDF5 text.
  - `array_summary`: statistics and the min/max outline `GET /api/hdf5/value` adds for numeric arrays.
- `backend/services/hdf5_units.py`:
  - Pure scalar coercion/unit conversion helpers for detector metadata extraction.
- `backend/services/series_paths.py`:
  - The data-root-relative names `/api/series` returns, resolving the folder once rather than every file.
- `backend/services/series_summing.py`:
  - Background job manager for series aggregation operations.
- `backend/services/frame_window.py`:
  - Consecutive frames summed or averaged per request for `GET /api/frame?count=N` and `GET /api/image?count=N` (a series of one file per frame), with gap pixels kept as markers.
- `backend/services/series_output_files.py`, `backend/services/series_reduction.py`:
  - The two halves of the series job it inherits: where an output file goes and what metadata and geometry it carries; reducing a group of frames and the type the result is written in.
- `backend/services/series_ops.py`:
  - Series grouping/masking helpers used by summing workflows.
- `backend/services/remote_stream.py`:
  - Remote frame decode, metadata normalization, in-memory stream snapshot logic.
- `backend/services/jungfraujoch_preview.py`:
  - ZeroMQ preview subscriber, CBOR/Stream2 decode, and mapping to remote snapshot metadata.
- `backend/services/simplon.py`:
  - SIMPLON endpoint URL/mode helpers and monitor/mask fetch logic.
  - Base-URL normalization (bare host/IP accepted), failure classification, and connection probe.
- `backend/services/simplon_control.py`:
  - SIMPLON reads and writes for the Detector tab: API version detection, descriptors and status (including SIMPLON 1.6 keys), the allowed commands and the background command runner, the detector's file list and series download.
- `backend/services/path_policy.py`:
  - Shared path safety policy and extension filtering helpers.
- `backend/services/directory_scan.py`:
  - Depth-, entry- and time-bounded directory walks for file/folder discovery and the newest-matching-file search, reporting whether a scan was cut short.
- `backend/services/scan_cache.py`:
  - TTL cache for scan results with single-flight loading, so concurrent pollers share one walk.
- `backend/services/os_actions.py`:
  - Shared desktop open actions and native picker integrations.
- `backend/services/companion_files.py`:
  - The metadata files next to an HDF5 data file (`.nxs`, `_master.h5`, Odin's `_meta.h5`), found by name.
- `backend/services/picker_start.py`:
  - Where the native file and folder choosers open: the data root, then the last folder picked.

- `backend/services/handoff_queue.py`:
  - The thread-safe in-memory queue behind the handoff endpoints.
- `backend/services/content_disposition.py`:
  - A `Content-Disposition` header for a download, whatever characters its file name holds.
- `backend/services/log_safety.py`, `backend/services/log_tail.py`:
  - Making a caller-influenced string safe as one log line, and reading the end of the log for View Log.
- `backend/services/ui_prompts.py`:
  - Titles for the native file and folder choosers, in the user's language.
- `backend/services/update_check.py`, `backend/services/update_download.py`, `backend/services/update_apply.py`, `backend/services/update_handoff.py`:
  - The GitHub release check, downloading and verifying a release asset, applying it where that is safe, and elsewhere (macOS, the Windows portable zip) showing it and quitting ALBIS so it can be installed.

## Backend Support Modules

- `backend/request_guard.py`, `backend/response_compression.py`:
  - Middleware: rejecting cross-site requests made on the user's behalf, and client-aware response compression.
- `backend/log_format.py`:
  - The one layout of log lines for the backend, uvicorn and the launcher.
- `backend/server_logging.py`:
  - The request log middleware, which keeps routine polls quiet until they fail, and the startup line saying what a non-loopback bind accepts.
- `backend/launcher_server.py`:
  - The launcher's server socket and discovery: binding the port (the last start's again when `server.port` is 0), waiting for the server to answer, and the `server.json` that remembers it.
- `backend/version.py`, `backend/build_info.py`, `backend/install_kind.py`:
  - Which version, which build, and how this copy was installed; the update check decides what to offer from them.
- `backend/detector_profiles.py`:
  - Detectors recognised by serial number, with their geometry.
- `backend/file_associations.py`, `backend/host_env.py`:
  - The file types ALBIS registers with the desktop, and a clean environment for programs ALBIS starts.

## Format and Detector Parsers

- `backend/image_formats.py`:
  - TIFF/CBF/EDF readers and writers, series file names, reading a frame with its header in one pass.
- `backend/services/dectris_tiff_tag.py`:
  - The private DECTRIS TIFF tag: reading its IFD into SIMPLON metadata, packing it for an export, rebasing its offsets.
- `backend/services/pilatus_header.py`:
  - Parsing a PILATUS mini-CBF text header.
- `backend/services/tiff_tag_text.py`:
  - A TIFF's baseline tags as `name value` header text, for a TIFF with no description of its own (what fabio read through Pillow).
- `backend/services/export_header.py`:
  - The mini-CBF header and provenance lines written into an exported CBF or TIFF.
- `backend/services/image_values.py`:
  - Turning loosely typed metadata values (scalars, lists, arrays, bytes) into numbers and text.
- `backend/services/detector_geometry.py`:
  - Multi-panel geometry: DIALS `.expt` files, geometry embedded in an ALBIS HDF5, the PILATUS 12M blueprint.
- `backend/services/mythen.py`:
  - MYTHEN strip-detector acquisitions, assembled into a frames-by-channels image.

## Tests

- `tests/test_api_contracts.py`:
  - API schema/contract assertions (request strictness and OpenAPI response docs).
- `tests/test_api_smoke.py`:
  - End-to-end HTTP smoke tests (health + remote stream flow).
- `tests/test_handoff_api.py`:
  - Handoff route contract and queue-cap behavior checks.
- `tests/test_config.py`:
  - Config normalization and validation edge cases.
- `tests/test_series_helpers.py` and `tests/test_series_summing_service.py`:
  - Series detection and job-level behavior tests.
- `tests/test_remote_stream_helpers.py`:
  - Remote stream metadata and decode helper tests.
- `tests/test_path_policy.py`, `tests/test_binary_response_utils.py`, `tests/test_hdf5_units.py`, `tests/test_os_actions_helpers.py`, `tests/test_picker_start_folder.py`, `tests/test_companion_metadata.py`, `tests/test_vds_dtype.py`, `tests/test_nxmx_geometry.py`:
  - Focused utility-level regression coverage for extracted shared modules.
- `tests/test_detector_control.py`, `tests/fake_simplon.py`:
  - Detector tab endpoints against a simulated SIMPLON detector control unit; `test_scripts/fake_simplon_dcu.py` runs the same simulation by hand (`--thresholds 1-4`, `--api-version 1.6.0`).
- `tests/test_openapi_key_contract_baseline.py`:
  - Key OpenAPI contract snapshot parity check for compatibility-sensitive endpoints.

## Packaging and Release

- `VERSION`:
  - Single source of truth for release version.
- `scripts/version_info.py`:
  - Build metadata helper reading `VERSION`.
- `ALBIS.spec`:
  - PyInstaller bundle definition.
- `scripts/live_check.mjs` (`npm run ui:live`), `test_scripts/fake_simplon_dcu.py`, `test_scripts/fake_jfjoch_publisher.py`:
  - The live-source check in Chrome against a simulated detector and JUNGFRAUJOCH stream; see [Live Test Plan](LIVE_TEST_PLAN.md).
- `docs/PACKAGING.md`:
  - How the PyInstaller bundle and the per-platform installers are built.
- `docs/RELEASE_CHECKLIST.md`:
  - Human release procedure and verification checklist.

## Where To Add New Features

- New HTTP endpoint:
  - Add request/response models in `backend/api_models.py`.
  - Implement endpoint in the relevant `backend/routes/*.py` module.
  - Wire dependencies from `backend/app.py` only if new runtime deps are needed.
  - Add/extend contract tests in `tests/test_api_contracts.py`.
- New backend computation/integration:
  - Put reusable logic in `backend/services/*` instead of route handlers.
- New frontend panel/workflow:
  - Add DOM structure in `frontend/index.html`.
  - Implement domain behavior in the relevant `frontend/modules/*` controller/binding module.
  - Keep `frontend/app.js` changes limited to composition wiring/wrapper callbacks/context assembly.
  - Add styles to the area's file in `frontend/styles/` (see the UI Guide).
- User-visible behavior changes:
  - Update `README.md`, `CHANGELOG.md`, and relevant docs in `docs/`.
