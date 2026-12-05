# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- **Cancel stops an update download at once.** In **Help → Check for Updates**, Cancel used to wait for the download to read its next 256 KB. On a slow connection that could take long enough that the button seemed to do nothing, and the dialog kept saying it was downloading. The dialog now shows the download as cancelled straight away. ALBIS removes the partial file once the connection lets go, and a new download can start right away. ([81888171](https://github.com/SaschaAndresGrimm/ALBIS/commit/81888171))
- **An update download that broke off can be started again.** When the connection dropped or timed out, the dialog said the download did not complete but offered only **Open Release Page**. It now offers **Download Update** again. A download that fails its checksum or signature check still points to the release page, because fetching the same file again would not help. ([b5ec6854](https://github.com/SaschaAndresGrimm/ALBIS/commit/b5ec6854))
- **Reloading the page during an update download shows the download.** The update dialog that opens at startup did not ask ALBIS whether a download was already running. It offered **Download Update**, and the click then failed with "already in progress" while the file was still arriving. It now opens onto the progress bar. Starting a download that another tab already started shows that download too. ([7ecdab19](https://github.com/SaschaAndresGrimm/ALBIS/commit/7ecdab19))
- **The update dialog stops asking for progress once it is closed.** Closing it while a progress request was on its way left the dialog asking every half second in the background. If ALBIS stopped answering, an open dialog stayed on "downloading" forever. It now stops after ten seconds without an answer and says the download did not complete. ([7ecdab19](https://github.com/SaschaAndresGrimm/ALBIS/commit/7ecdab19))
- **Installing an update starts the installer once, even after a double click.** Two Install requests a moment apart could both start the installer, or both write the new AppImage. ([ccfe6889](https://github.com/SaschaAndresGrimm/ALBIS/commit/ccfe6889))
- **Quit and Open Disk Image opens the disk image once, even after a double click.** A second click while the first request was on its way sent it again. The same holds for **File → Quit ALBIS**. If the disk image cannot be opened, for example because the file was moved, the dialog now checks again what is on disk instead of offering the same button. ([30679650](https://github.com/SaschaAndresGrimm/ALBIS/commit/30679650))
- **Install says why when it cannot run.** If a live watch or another job started after the dialog was drawn, clicking **Install** did nothing. The dialog now shows the reason. ([30679650](https://github.com/SaschaAndresGrimm/ALBIS/commit/30679650))
- **A failed update check is tried again after 30 seconds.** A network blip at startup made every **Check for Updates** for the next five minutes say the check was unavailable. ([30679650](https://github.com/SaschaAndresGrimm/ALBIS/commit/30679650))
- **The update dialog speaks your language throughout.** Some lines in **Check for Updates** came from ALBIS's server in English whatever the interface language: why a check failed, why a download was deleted (a wrong checksum, or a checksum list not signed by the ALBIS release key), why it could not be verified, and the note to close ALBIS after installing. The dialog now writes each of them itself, in all 13 languages. The English details still go to the log. ([44f6890d](https://github.com/SaschaAndresGrimm/ALBIS/commit/44f6890d))

### Security

- **In-app update downloads come only from ALBIS's own releases.** ALBIS accepted a download from any GitHub repository and checked it against the checksum list published beside it. A release in another repository brings a checksum list that matches its own file, so the check proved nothing. A program on the computer, or anyone on the network when ALBIS serves to the network, could have had ALBIS fetch such a file, and install it where in-app install is allowed. Only `github.com/SaschaAndresGrimm/ALBIS/releases/download/` is accepted now, and the file name has to be the one the URL fetches. ([f6262135](https://github.com/SaschaAndresGrimm/ALBIS/commit/f6262135))

## [0.51.0] - 2026-12-06

### Added

- **ALBIS reads XDS's results: Analysis → XDS Results.** Choose the folder XDS wrote to, and ALBIS shows the space group, cell, resolution, ISa, completeness, CC½ and anomalous correlation, and the beam centre and distance XDS refined beside the data's own. The resolution rings and the d readout use XDS's refined geometry by default; a beamline whose files state a beam centre off the detector (as one customer's said 1077, 1107 on an EIGER2 1M) had wrong rings on every frame until now. The geometry is its own source, tagged *XDS* in Resolution Rings, and leaves Data → Detector Geometry's manual override alone. The section's switch draws the reflections of `XDS_ASCII.HKL` as diamonds coloured by I/σ: in **Auto**, every reflection with part of its intensity on the frame on screen, from XDS's reflecting range, so every spot has a marker even when its reflection is centred a few frames away. Zoomed in, the diamonds enclose their spots; **Labels** (Auto, All, Off) writes their hkl in the ring labels' box from 6× zoom, and the reflection under the pointer is labelled at any zoom. Pointing at one shows its hkl, I/σ, share of the frame and the frame it is centred on in the status bar, a click pins it, and **Find hkl** goes to a reflection. With **Sum** on, the counts say *in view*. **Per image** plots one or two values of `INTEGRATE.LP` against the frame, and handles like the ROI plots: click to go to a frame, drag and zoom, resize, save as CSV or PNG. **Statistics…** shows `CORRECT.LP`'s shells and totals, the lattices from `IDXREF.LP`, and XDS's warnings. The run stays when another file is opened: one from the same collection keeps it, while another collection sets it aside with the reason and **Use anyway**. Since collections can share a template name, a detector and a wavelength, ALBIS also checks that XDS's strong reflections sit on the frame's spots. **Recent runs…** offers the last five. The Data tab's geometry file also takes `GXPARM.XDS`, `XPARM.XDS`, `XDS_ASCII.HKL` or `XDS.INP` now. ([#231](https://github.com/SaschaAndresGrimm/ALBIS/pull/231))
- **Settings → Viewer → Readout beside the cursor.** The box beside the mouse on the image shows **Short** (the pixel's position, value and d, and over an XDS reflection its I/σ), **Full** (everything the status bar shows) or nothing (**Off**). The status bar always shows all of it, with an XDS reflection as an entry of its own after the pixel's. Short is the default: the long line covered the pixels next to the one pointed at. Over a reflection the box opens on the side with fewer reflections. ([f404838d](https://github.com/SaschaAndresGrimm/ALBIS/commit/f404838d))

### Security

- **The downloads now carry OpenSSL 3.5.10 and SQLite 3.54.1, and on macOS and Linux expat 2.11.0.** The Python interpreter bundled into the macOS, Windows and Linux apps moves to python-build-standalone 20261201 (still Python 3.13.18). This fixes 13 published advisories rated high in the OpenSSL 3.5.9 and SQLite 3.53.1 it replaces. Fixed in OpenSSL: CVE-2026-84786, CVE-2026-88823, CVE-2026-95691, CVE-2026-95692, CVE-2026-107493, CVE-2026-107494, CVE-2026-107496, CVE-2026-121482, CVE-2026-124709; in SQLite: CVE-2026-11824, CVE-2026-119373, CVE-2026-119374, CVE-2026-119379. Two high advisories remain on every platform, because no fixed release exists for either yet: CVE-2026-119586 in SQLite, and CVE-2026-120757 in HDF5 2.0.0, which h5py bundles. On Windows the interpreter still uses the expat 2.9.0 that comes with Python itself, which has four high advisories of its own (CVE-2026-113351, CVE-2026-115506, CVE-2026-117610, CVE-2026-118370); that changes with a newer Python 3.13 release, not with this update. ([#230](https://github.com/SaschaAndresGrimm/ALBIS/pull/230))

### Fixed

- **The status bar stays still while the mouse moves.** The cursor readout (X, Y, value, d, and an XDS reflection's note) is now the last entry, after **Sum of N frames**, **Flatfielded** and **Inpainted**, which used to jump left and right as the readout grew and shrank with every move. The zoom entry keeps its width too, so zooming no longer shifts what follows it. ([#232](https://github.com/SaschaAndresGrimm/ALBIS/pull/232))
- **The built-in help (F1) is accurate again, and its shortcut list is complete.** It left out the **Tools** tab of the Settings dialog, pointed to a **Versions** button for copying the build where the control is **Copy build info** in **Help → About**, and did not list `↑`/`↓` (step by **Step**, or change the threshold) or `Tab` (play and pause), which the User Guide's table now lists as well. The magnifier's line showed `Shift` in the wrong column. Installation details that only matter before ALBIS first starts (the Windows SmartScreen screen, file associations) are left to the README and the guides. ([299434f0](https://github.com/SaschaAndresGrimm/ALBIS/commit/299434f0))

## [0.50.2] - 2026-12-03

### Added

- **The 3D View can open in a window of its own, as large as the screen.** A new button in the 3D View's title opens the view in a separate window, which keeps following the box, the frame, the contrast and the colour map of the main window. In the side panel the view could only be made taller, never wider than the panel; anyone used to adxv's large 3-D window can now put the view on a second screen and keep moving the box over the image. The main window sends the window what to show, so nothing is loaded twice and it also works for live streams. **Bring back** in the panel, or closing the window, returns the view to the panel. Wire mesh and Log height are shared between the two.

### Changed

- **ALBIS remembers the Sum setting for the next start.** The count chosen next to the frame number (**Sum 10**, say) and **Sum** or **Mean** are in effect again after ALBIS or the page is restarted, and the step follows the sum as before. Finely sliced data shows little frame by frame, so anyone who always looks at it 5 or 10 frames at a time had to set the sum again at every start. **Single frame** turns it off, and that is remembered too. The setting is kept per browser, like the theme.

## [0.50.1] - 2026-12-02

### Changed

- **The spot finder now looks for up to 1000 peaks by default, and accepts up to 2000.** **Peaks to find** started at 100 and stopped at 1000; it now starts at 1000, so a frame with many reflections is no longer cut off at the 100 strongest unless you ask for that, and a crowded one can be asked for up to 2000. The signal-to-noise threshold still decides what counts as a spot; the number is only a ceiling. The detector now weighs up to 8192 candidate pixels instead of 4096, so a large count has enough to choose from. Replacing a weaker candidate in that pool is now a heap operation instead of a rescan of the whole pool, so a frame with thousands of strong candidates no longer slows the search.

- **Finding peaks is faster, and clicking a peak in the list no longer rebuilds the list.** Two costs are gone from every search. The signal-to-noise test used to tabulate the whole frame (about 200 MB on a 16-megapixel detector) before looking at a single candidate, although a typical diffraction frame has only a few thousand. It now adds up the small window around each candidate directly, and builds the tables only if a busy frame asks for more windows than the tables would cost. And when no pixel mask or saturation limit is in use, which is the usual case, the search no longer asks about every pixel and every neighbour whether it is masked. On a synthetic 4096 × 4096 photon-counting frame at 2 % fill the search went from about 200 ms to about 70 ms with the same peaks; at 15 % fill, from about 390 ms to about 335 ms. Selecting peaks in the list or in the Min/Max Finder's list (a click, Ctrl/Cmd-click, Shift-click) now only changes the highlight; with 2000 peaks it used to rebuild all 2000 rows, about 70 ms per click, and lose the scroll position.

### Fixed

- **The Dataset list no longer offers a lookup table as an image, and no longer opens one on its own.** A DECTRIS master file carries the detector's own arrays next to the frames: the flatfield, the pixel mask and the count-rate correction table. The table is two columns wide (and empty when the detector writes none), yet it counted as a 2D float array, so it was in the list and, in a master without frames, was selected for you and showed a black canvas where "No image datasets found" belonged. An array now has to be drawable to be listed: no empty dimension, and a 2D array at least 4 pixels on each side, which leaves out the N × 2 table. The flatfield, the pixel masks and anything under `detectorSpecific` are listed after the frames, in a **Detector calibration** group, and are never chosen for you. When a file holds nothing else, ALBIS says so and leaves the choice to you. A mask saved from **Pixel Mask** still opens as the data when it is the only picture in its file. `GET /api/datasets` gains `kind` (`data` or `calibration`) on image entries.

## [0.50.0] - 2026-11-27

### Added

- **A box ROI can be shown in 3D.** Tick **3D View** under the box's profiles in **Statistics and ROI**, and the pixels of the box become a surface whose height is their value, in the image's colour map, contrast and mask colours, like adxv's 3-D magnify window. A profile shows a spot along one axis at a time; the surface shows its whole shape at once: one sharp peak or a split one, a flat top where it saturates, a lone hot pixel, how it sits on the background. Drag to turn it, Shift-drag or right-drag to move it, scroll to zoom and Shift+scroll to stretch the heights; **Wire mesh** draws the grid alone and **Log height** lifts faint signal next to a strong spot. Hovering over a point gives its pixel and value. A box over the whole detector (**Whole frame**) is shown in blocks, each as high as its highest pixel, so a single bright spot still stands out; a note under the view gives the block size. The view follows the frame, the contrast and the colour map, and saves as a PNG like the other ROI plots. It needs WebGL2, which current browsers have; where it is missing, the view says so.

- **On a Mac, Quit and Open Disk Image finishes an update in one click.** Once **Download Update** has fetched and verified the new disk image, the button opens the image and quits ALBIS. All that is left is to drag ALBIS to Applications and start it again. Before, the dialog only offered **Show in Folder**, and dragging the new ALBIS over the old one then failed: Finder will not replace an app that is still open, and nothing said that ALBIS had to be quit first, from the Dock or **File → Quit ALBIS**. The Windows portable archive had the same problem, because files in use cannot be overwritten, so it gets **Quit and Show in Explorer**. Running work is asked about first, as with **Quit ALBIS**, and if the download cannot be shown, ALBIS stays open. The Windows installer and the AppImage do not need this: the installer closes ALBIS by itself, and the AppImage can be replaced while it runs.

## [0.49.1] - 2026-11-27

### Fixed

- **ALBIS starts again on Windows after an upgrade from an older version.** Since 0.48.0, installing over an older ALBIS (from before 0.48) opened the browser on a page that never loaded. The installer copied the new files over the old ones and left the rest in place. One old leftover, the `httptools` folder, made the server pick a component that 0.48.0 no longer ships, so every request failed. Nothing about this reached `albis.log`, because the server's own error messages only went to a console the Windows app does not have. The installer now clears ALBIS's library folder before it copies the new one. The server always uses the components that ship with it, whatever is lying around. Its errors now go to `albis.log` as well. If you are stuck on a page that never loads, uninstall ALBIS and install it again.

### Changed

- **Rings and markers stay readable on a light image.** On the default Albula HDR map, which is white where nothing was counted, the amber peak circles looked thin and brownish and the magenta rings lost their edge, because the halos behind them were tuned for a dark frame. ALBIS now looks at the colour map and Invert, and on a light image it draws the halos dark and heavier and warms the amber a step; the user rings turn a brighter blue. On a dark image nothing changes, and the hues are the same in both, so a ring or a peak is recognised at a glance. The highest-pixel squares of the Min/Max Finder are coral instead of pink, because a pink square next to the magenta reference rings read as part of them.

## [0.49.0] - 2026-11-26

### Added

- **Whole frame sets the ROI to the whole frame in one click.** The button sits next to **Clear ROI** in **Statistics and ROI**. With no ROI drawn, the statistics already describe the whole image, but the profiles and the histogram need a region, and drawing one from corner to corner by hand is fiddly and rarely exact. **Whole frame** makes a box from the first pixel to the last, so **Profile along X / Y** and **ROI Histogram** cover the whole detector; in Line, Circle or Annulus mode it switches to Box ROI.

- **Each ROI plot can be saved as a PNG.** A download button in the plot's header, next to its settings, saves the profile or histogram as it is on screen, for a slide or a lab notebook. **Export CSV** gave the numbers, but a picture of the plot meant a screenshot. The PNG has the plot's title and a line naming the file, the frame and the ROI above the plot, so it still says what it shows once it is away from ALBIS.

- **A box or line ROI can be typed in.** In Box and Line mode, **Start X**, **Start Y**, **End X** and **End Y** fields sit under the mode menu, as the centre and radius do for a circle. Start and End were only shown, so the same region on another file, or one a colleague described in numbers, had to be dragged by eye. The fields follow the ROI while you drag it; a typed value is rounded to a whole pixel and kept on the frame, and the ROI moves once all four are filled.

- **Copy puts the ROI statistics on the clipboard.** The button next to **Export CSV** copies the statistics as a two-column table: pasted into a spreadsheet it fills cells, pasted into notes it stays aligned. The values are the full ones, not the four digits the panel shows (a mean of 6.623123 rather than 6.623), and the first lines name the file, frame and ROI, as in the CSV. With no ROI drawn it copies the whole frame's statistics and says so. Export CSV was the only way to get the numbers out, and it writes a file with every plot's data too.

### Changed

- **The ROI Histogram shows where the pixels are, not where one bright pixel is.** The bins ran evenly from the ROI's lowest value to its highest, so one pixel at 4086 in an ROI where 99 % of the pixels are below 30 put 96 % of them in the first bar and left the rest of the plot empty. The histogram now opens on the range holding all but the outermost 0.1 % of the pixels at each end, whenever those tails would more than double the axis, and says in the plot's corner how many pixels lie beyond it ("234 px at or above 198 →"); zooming or panning out still reaches them. The count axis is logarithmic at first, since a few values near zero would otherwise flatten everything else. With whole-number data every bar spans the same number of values: a bar 21.3 counts wide held 21 values or 22 in turn, which drew a regular comb the data does not have. Auto bins are never narrower than two screen pixels. On a whole EIGER2 16M frame the histogram takes about 4 ms instead of 0.8 s per frame step, as it is now counted from the table the BG/FG pixel counts already build.

- **The ROI Histogram is switched on in its own title, under the profiles.** The **Histogram** box sat above the profiles, next to **Export CSV**, and ticking it opened the histogram at the bottom of the panel, usually out of view, so it looked as if nothing had happened. The histogram's card now always shows its title, **ROI Histogram**, with the box in it; ticked, the plot opens right there.

### Fixed

- **Zooming out on an ROI plot's count or intensity axis stops.** The wheel zoomed y out without limit: a few turns over a log count axis took it to 10^50, the data a flat line along the bottom, and an axis of counts could zoom out below zero. Zooming out now stops once the data fills a quarter of the axis, or on a log axis once it is two decades wider than the data (a histogram with counts up to 50000 stops near 5 million), and data that is never negative keeps the axis at zero or above. Zooming in, panning and typed limits are unchanged.

- **Log axes label their ticks 1e+3, 1e+6, … instead of 1.000000e+3.** On a log axis reaching a million or more, every power of ten was written with up to six zero decimals, as if it had to line up with the axis's largest value.

## [0.48.1] - 2026-11-25

### Changed

- **The Data Source section lines up, and every setting a source needs is in sight.** The fields had two widths and uneven gaps, and the folder and file buttons showed only a sliver of their icons. Now each row has its label, its field and, where there is one, its button in the same columns. **Watch folder** sits right under **Folder**, with its pattern, file types and poll interval appearing below it when switched on; it was hidden in **Advanced source settings**, as were JUNGFRAUJOCH's **Preview Endpoint**, which the preview cannot start without, and the folder's progress while watching. **File System** (on a remote server) now comes before **Folder**, whose list it decides. **Advanced source settings** gives way to **Connection options**, shown only for a live source and holding only what can stay at its default: SIMPLON's API version and timeout, the remote stream's source ID and poll interval, JUNGFRAUJOCH's source ID, topic, channel and poll interval. **Test** sits under the address it tests.

- **A live source without its address asks for it.** Choosing SIMPLON Monitor or JUNGFRAUJOCH Preview with an empty address put "SIMPLON monitor active." in the section's header, although nothing could arrive. The header now says "Enter the detector's address to begin." (or the preview endpoint), and the cursor goes into that field. While a folder is watched, the header says **File · watching**; with a plain file it no longer repeats **File** next to the open section's **Data Source** field, but still shows it when the section is closed.

- **The Peak Finder no longer repeats the detector geometry.** Its section showed the same line as Resolution Rings (distance, pixel size, energy, beam centre, with **Edit**), although finding peaks does not use the geometry: only the table's **d (Å)** column does. With both sections open, the line appeared twice. Hold the mouse over the **d (Å)** header to see where the values come from (**Data → Detector Geometry**). The status line now says how many peaks were found "on this image" rather than "on this frame", which was wrong when several frames are shown added together.

### Fixed

- **Pixel values on floating-point images no longer come and go as you zoom.** A float value was shortened to fit its pixel by counting characters at a fixed width, but drawn in a font that grows with the zoom, so at many zoom levels one value came out wider than its pixel, and then no value was drawn at all. Which zoom levels it hit depended on the values in view, so the numbers seemed to appear at random or not at all. Each value is now shortened to the width it is really drawn at, and should one still not fit, only that one is left out. The same applies to images and animations exported with pixel values.

- **The focus ring of the first and last field in a side-panel section is no longer cut off.** A section's content clips at its edges, for the fade when it opens and closes, and the fields in its first and last row reached those edges, so the blue ring of the focused field lost its top or bottom (the Data Source field, for one). The content now has room for the ring; nothing in the panel moves.

## [0.48.0] - 2026-11-23

### Added

- **The image can show several consecutive frames added together, so a weak signal stands out.** The new button next to the frame number, **1 frame** at first, opens a small panel: type any count from 1 to 1000 or pick 2, 5, 10, 20, 50 or 100, choose **Sum** or **Mean**, or go back to a **Single frame**; `[` and `]` take fewer or more. At frame 121 with 10, the image is frames 121 to 130 added up, the button reads **Sum 10** (or **Mean 10**) and the timeline **121–130 / 3600**. The step follows the count, so the arrow keys and **▶** go through the series ten frames at a time without skipping or repeating any, which makes a long series quick to look through; a step set by hand stays, for a sliding window. The footer says **Sum of 10 frames** while it is on, and a click on it opens the panel; statistics, profiles and pixel values are those of the combined image. Gap and defective pixels stay masked rather than adding up to huge counts (an EIGER's 0xFFFFFFFF, a PILATUS CBF's -1 and -2), and a sum of 32-bit frames stays 32-bit when it fits, so it loads no slower than a frame. Ten frames of a 1M EIGER2 file take about 0.1 s. This works for frames in one HDF5 file and for a series of one file per frame (CBF, TIFF, EDF); not for a live detector.

- **Convert Dataset and Export Animation write what the Sum shows.** With **Sum 10** on, **Current view** writes the ten frames on screen added up, in one file, and **All frames** or a **Range** writes one file per ten frames, each frame in exactly one file; before, the dialog wrote the single frame while the screen showed the sum. The dialog says so above the choices, the file names carry `_sum10`, and each header says `sum of 10 frames 121-130`. Inpaint, Flatfield and the 16- and 32-bit types apply to the sum as to a frame. A sum's header leaves out the detector's count cutoff, which ten frames together exceed without any pixel being saturated: kept, the export marked those pixels -2. In **Export Animation**, each frame is a sum, window after window: **Use every** gives way to **Each frame: Sum of 20 frames**, so the two settings cannot combine into overlapping windows.

### Changed

- **Export Image and Export Animation are shorter: why an option is unavailable is in its tooltip.** A greyed-out **Include overlays** or **Pixel values** had its reason written underneath ("Nothing to overlay — switch on Resolution Rings or the Peak Finder first", "Needs 25 px or more per detector pixel…"), up to three lines each, which made both dialogs crowded whenever nothing was drawn. Hold the mouse over the option to read it, as for the Flatfield box in Convert Dataset and other unavailable controls.

- **The downloads no longer include HDF5 compression filters that detector data does not use, nor two optional web-server speed-ups.** Of the twelve compression filters ALBIS carried for HDF5 files, seven are for other kinds of data: the lossy compressors ZFP, SZ, SZ3, SPERR and HTJ2K (JPEG 2000), which store simulation and climate data approximately and are not used for photon counts, JPEG-LS for satellite imagery (FCIDECOMP), and bzip2. Each carried compression libraries of its own, so leaving them out takes eleven entries off the bill of materials and about 13 MB off the download. Everything DECTRIS detectors and Jungfraujoch write still opens (bitshuffle with LZ4 or Zstd, and LZ4), as do files repacked with Zstd, Blosc or Blosc2, and gzip. A file compressed with one of the filters left out lists its datasets but cannot show a frame; ALBIS run from the source code still reads it. The built-in web server also no longer takes uvloop and httptools, faster replacements for parts of Python that a server for one person does not need, and whose built-in C libraries the bill of materials could not see.

- **The Linux downloads are less than half their former size.** The Linux tarball and AppImage were about three times as large as the Windows and macOS downloads (137 MB against 45 MB). Most of that was debug information that the Linux builds of Python and of several libraries carry, used only to step through their C code in a debugger: the Python runtime alone was 140 MB unpacked, of which about 20 MB is the program. The Linux build now removes it, as the Windows and macOS builds in effect always did. Nothing changes in how ALBIS runs. With the filters above gone as well, the arm64 download goes from 119 MB to 52 MB.

- **The downloads are smaller again: the Linux tarball is now a `.tar.xz`, and the macOS disk image uses stronger compression.** The Linux tarball is packed with xz instead of gzip (32 MB instead of 50 MB for arm64), so it is now `ALBIS-linux-<arch>-v<version>-<commit>.tar.xz`; `tar -xf` unpacks it on every distribution ALBIS supports. The macOS disk image is compressed with lzma instead of zlib (34 MB instead of 43 MB); it opens as before on macOS 14 and later. Every download also leaves out about 3 MB the program never used: the frontend's test suite, the README's screenshot, two unused splash pictures, and icons used only to build the installers.

## [0.47.0] - 2026-11-20

### Added

- **1:1 in the View tab shows each detector pixel on exactly one pixel of the screen.** Nothing is enlarged, shrunk or blended, so you see the data as it is, at the sharpest the screen can show it. It is also in the command palette as **View: Zoom 1:1**.

### Changed

- **The zoom now counts screen pixels, so 1x means one detector pixel on one screen pixel on every display.** It counted pixels of the page, which a Retina screen draws with 2 × 2 of its own and Windows at 150 % scaling with 1.5: there, 1x showed a quarter of what the screen could, and at 1.5 the browser had to draw some detector pixels one screen pixel wide and the next two, which put stripes into fine structure that were not in the data. The zoom slider, the zoom field, the footer and **As on screen** in the export dialogs all use the new count, so on a Retina screen the same view now reads 2x where it read 1x, and **As on screen** exports at the screen's full resolution. The image is also placed on whole screen pixels, so at a whole-number zoom every detector pixel is equally wide. When the window moves to a screen with another resolution, or the page is zoomed, the zoom you see stays where it was.

- **Each download now comes with its own bill of materials, listing what is actually inside it.** A release carried one SBOM made by scanning the source repository. It named only the sixteen packages ALBIS asks for directly, missed the packages those pull in, the Python interpreter and the PyInstaller starter that every download contains, and listed development tools that never ship. Each build now writes `ALBIS-<platform>-<version>.cdx.json` (CycloneDX) from what PyInstaller actually packed, so the Windows, macOS and Linux files each describe their own download, and a security review or a vulnerability scanner can check exactly what a facility installed. They also name the C libraries inside the packages and the interpreter, with their versions (HDF5, OpenBLAS, libzmq, OpenSSL and others), which is where many security advisories land. The build stops if a package is installed at another version than the one pinned. The files are covered by the signed `SHA256SUMS.txt`, as before. The Docker image now carries a bill of materials and a build provenance record in the registry, too.

- **The downloads now carry current OpenSSL, SQLite and expat.** The Python interpreter inside the macOS and Windows apps came from GitHub's standard builds, which use older versions of these libraries with published security advisories, one of them rated critical (OpenSSL 3.0.21 on macOS). All three platforms are now built on the same interpreter, python-build-standalone with Python 3.13.18, carrying OpenSSL 3.5.9, SQLite 3.53.1 and expat 2.10.0. Each release now checks its bill of materials against the public vulnerability databases before it is published, and stops on a critical finding. The downloads also no longer include lxml, an XML library that only one rarely used image format (XSD) loaded, and that reads it just as well without: on Windows it carried an old libxml2 with three critical advisories. Nor do they include SQLite, a few web-server extras (auto-reload, `.env` files, YAML configs), packaging tools, or the Pillow image library with its six codec libraries (JPEG, JPEG 2000, TIFF, WebP, fonts, colour profiles), none of which ALBIS needs: less code shipped is less code that can turn up in an advisory. A TIFF without a text header of its own, such as an EIGER2 monitor TIFF, still shows its detector model and software in the header view, now read directly from the file's tags.

- **Zoom into a box on an ROI plot with the right mouse button, as you draw a region on the image.** Right-drag, or Ctrl-drag on a trackpad with one button, draws the box; it was Shift-drag, which on the image sets the contrast, so the same key meant two things. A Shift-drag on a plot now pans like a plain drag. The plots' info button describes all the ways to pan and zoom, including dragging an axis and **↶ Previous view**.

### Fixed

- **An ROI plot can be dragged up and down from the start.** As a plot first opens, its value axis is fitted to the data with a small margin. Dragging the plot or its value axis was held inside the data's range, so it could only snap the axis onto the data and then not move: the curve rescaled slightly, which looked like a reset, instead of moving. The value axis now follows the drag past the data, stopping only when a tenth of the plot would no longer show any of it, so the curve cannot be lost. The x axis still stops at the ends of the profile, beyond which there is nothing to show.

## [0.46.0] - 2026-11-19

### Added

- **Linked windows can step and play through frames together.** The link menu in the header has a new **Frame** option. With it on, stepping with the arrow keys, the slider or the previous and next buttons in one window moves the other linked windows by the same number of frames, and **Play** in one window plays them all. The windows keep the gap in frames they had when you linked them, so frame 10 next to frame 12 stays two apart, for comparing a frame with the one after it or two series whose event starts at different frames. A window that loads its frames more slowly skips some to keep up rather than slowing the others down. **Stop** in any window stops them all. **Frame** is on whenever windows are linked; untick it to step each window on its own.

- **ROI plots can be panned along one axis by dragging on it.** Dragging inside a plot moves both axes at once, so sliding along a profile also nudged the intensity range up or down. Now a drag on the numbers below a plot moves only x, and a drag on the numbers to its left moves only y; the cursor shows a two-way arrow and the axis is shaded while it is under the pointer. Double-clicking an axis resets just that axis, and double-clicking inside the plot still resets both. On a log axis, panning now moves the curve with the pointer at any height; it used to move it faster or slower depending on where on the axis you were.

- **A zoomed-in ROI profile marks each sample with a dot.** Once you zoom in so far that the samples are at least 8 pixels apart, every pixel of the profile gets a small dot, so you can see which pixels you are looking at and that the line between two dots only joins them. While only the x axis is zoomed, the value axis keeps the same small margin above and below the curve as with automatic axes, so the highest and lowest points are no longer drawn on the frame.

- **ROI plots: zoom into a box, swipe along x, go back to the previous view, and see which point the tooltip reads.** Four additions to moving around a plot:
  - **Shift-drag** a box over a plot to zoom into it in one move, instead of many wheel notches. A flat box zooms only along x, a thin tall one only along y.
  - On a **trackpad**, a sideways two-finger swipe pans along x, as a horizontal scrollbar would, and **pinching** zooms at the speed your fingers move. Pinching used to zoom very slowly, and a sideways swipe did nothing. Shift with a mouse wheel also pans along x.
  - The new **↶ Previous view** button in a plot's header goes back one view after a zoom, a pan or a double-click reset, so you can look at the whole profile and return to the part you had zoomed into. It appears once there is a view to go back to.
  - Hovering over a plot marks the sample the tooltip is reading with a line and a dot (or an outline on a histogram bar). On a dense profile the number alone did not say which point it belonged to.

### Fixed

- **The x axis titles of the ROI plots are no longer cut off at the bottom.** "X pixel", "Y pixel" and "Intensity" lost the lower half of their letters, because the title was centred on a line just above the plot's bottom edge. It now sits fully inside the plot, below the tick labels.

- **Zooming an ROI plot with the wheel stays smooth down to a few pixels and keeps the point under the pointer in place.** The plots used to round the visible range to whole samples, and each wheel notch started from that rounded range. On a long range nobody noticed, but on a range of a few pixels every notch zoomed in by about two pixels whatever the wheel did, zooming out could get stuck, and the view slid sideways. The plots now show exactly the range you zoomed to, with the curve running to the edge of the plot, so every notch zooms by the same proportion at any scale. Zooming in stops at two samples across (and, on the value axis, at a millionth of the values shown, where only rounding noise is left), and zooming out on the x axis stops at the whole profile. The histogram's x axis now runs from the outer edge of the first bin to the outer edge of the last, so the bars line up with the axis labels; it used to run from centre to centre, half a bin off at each end.

- **Checking for updates on a remote ALBIS no longer offers "Show in Folder", and the download goes to your own computer.** When ALBIS runs on another machine and you open it in a browser, **Download Update** saved the file on that machine's disk and **Show in Folder** opened a file manager on its screen, where nobody could see it. Now the download goes through your browser, to your own computer, and the folder button appears only when ALBIS runs on the computer you are sitting at. If the folder cannot be opened there either (a machine without a desktop, say), ALBIS tells you where the file is.

### Changed

- **The ROI histogram's bars follow the light and dark theme.** They were always drawn in the same pale blue, which barely showed against the white plot of the light theme. They now use the same bar colour as the main histogram.

- **The ROI plots label their axes at round numbers.** The ticks used to split the plotted range into equal parts and label whatever value fell there, so a profile peaking at 0.13 read 0, 0.043, 0.087, 0.13 and a box from column 562 to 1699 read 562, 941, 1320, 1699, with the last label cut off at the edge. Ticks now sit on steps of 1, 2 or 5 times a power of ten: 0, 0.02, 0.04 … 0.12, and 600, 800 … 1600. The curve still fills the plot; the ends just carry no label when they are not round. A taller plot gets more ticks. The log scale is labelled at 0, 1, 10, 100 …, with 2 and 5 in between where there is room, and the d or Q axis above a profile shows round resolutions (10, 5, 4, 3, 2.5, 2 Å) where they fall, instead of whatever d sat above each pixel tick. The histogram's axes follow the same rules.

- **The mounted ALBIS disk image now shows the ALBIS icon.** Opening the macOS download used to put a generic grey drive on the desktop and in the Finder sidebar. It now shows the ALBIS icon on a silver drive, so the installer is easy to recognise and to eject.

## [0.45.1] - 2026-11-16

### Fixed

- **Add Poisson noise now gives an image of fractions noise of the right size.** On a floating-point image, such as a projection normalised or corrected by another program, each filled value was taken as a photon count, so pixels around 0.47 were replaced by 0, 1 or 2 and the filled gap stood out as a pattern of whole numbers. ALBIS now measures from neighbouring pixels what one count is worth in the image and draws the noise in counts, so a filled gap is as noisy as the pixels around it, in the viewer and in exports. An image with values below zero, such as one with a dark image subtracted, gets normal noise with the measured spread. Images of whole numbers get the same noise as before.

- **Convert Dataset keeps a floating-point image's values when it writes a TIFF.** A float image, such as a projection already corrected by another program, was rounded to whole numbers and written as signed 32-bit integers, so values around 1 came out as mostly 0s and 1s, without a warning. With **Data type** on **Automatic**, the TIFF is now written as 32-bit floats (64-bit if the source is 64-bit), and the dialog's summary says so. A CBF holds whole numbers only, so there the values are still rounded; the dialog now warns about that before the export.

- **The start screen no longer cuts off the DECTRIS wordmark in a tall or zoomed-out window.** With recent files listed, the picture's height kept growing with the window while its width stopped at 960 pixels, so the picture was cropped at its sides, the wordmark with it. It now keeps its proportions, and is never cropped whatever shape its space takes.

- **The Data Source status no longer says "Choose an image source to begin." with a file open.** The status tag kept the start-up text as its translation, so any time the page's text was translated again (a language switch, among others) that text came back over the current one, while the tag stayed blue. Every section's tags now keep what they show, and the Data Source status follows a language switch.

### Changed

- **The Convert Dataset dialog is grouped and shows long names by their end.** Its fields are now in the order of the questions it asks: what to write (format, frames, data type), then **Corrections** (Flatfield, Inpaint), then **Output** (folder, file prefix, overwrite). The file prefix has the full width of the dialog, where it had half, and the names the files will get are shown under it, shortened in the middle when they are too long so the frame number stays in sight; the summary above Start Export keeps the count, type and size. A long output folder or prefix opens scrolled to its end, the part that differs from one export to the next, with the whole path in the tooltip. Flatfield is one word now; while no flat is loaded, or the loaded one does not fit, its tooltip says why it cannot be ticked, instead of a label that wrapped onto two lines.

- **The Data Source tag shows the mode, "File", without the file's name.** The name is already in the header, the **Image File** field and the **File Inspector**. For SIMPLON, JUNGFRAUJOCH and a remote stream the tag still shows its state, such as "Live".

- **Tooltips are always on, and only where they help; the "Enable tool hints" setting is gone.** Most of the old hints, off by default, repeated the control's own label, such as "Operation" over the Operation dropdown, and covered it. Now an icon-only button shows its name, with its keyboard shortcut as a key (◀ shows "Previous frame ←"). A greyed-out control always says why it is unavailable, where before that needed the setting switched on. Buttons with words, labelled fields and checkboxes show nothing. The tooltip sits under its control and comes after half a second, then at once as you move along the toolbar; keyboard focus shows it too. The old hints that said more became "?" buttons: the mouse controls on the image (View, beside the zoom) and on the ROI plots, the BG/FG pixel counts in the ROI statistics, and the SIMPLON address format. A config file that still sets `ui.tool_hints` keeps loading; the key is ignored.

## [0.45.0] - 2026-11-13

### Added

- **A light theme.** **Settings → Viewer → Appearance** offers **Dark** (the default, as before), **Light** and **System**, which follows the computer's light or dark setting and switches with it. Light suits a bright room or a projector, where the dark panels were hard to read. The area around the image stays dark in both, because a bright surround makes faint signal in a frame harder to see; the image, the colour map and the overlays look the same in either. The choice belongs to the browser, like the side panel's width, so people sharing one ALBIS server each keep their own. The start screen, **Help → About** and **Help → Documentation** follow the theme as well, with the wave picture drawn light.

### Changed

- **Fields, tags and warnings are calmer, in both themes.** Text fields and dropdowns are filled wells whose edge appears on hover, instead of a box drawn round each one, and the fields in the side panel are a little more compact. In **Detector Geometry** the unit sits inside the field ("40 mm"), so the labels no longer wrap. Status tags beside section titles are soft tints without an outline, and a value that needs a look is amber everywhere (tag, notice and field), so one problem reads as one problem; red is left for what failed. The area around the image is a neutral grey instead of navy, the timeline's track is easier to see, and menus, popovers and dialogs lift off the page with a soft shadow.

- **The window is laid out as a workspace: one header, the image, a docked side panel and a timeline.** The side panel floated over the image as a card, covered part of the frame and left an empty band under itself; it now fills the right side of the window from the header to the bottom, and the image uses exactly the rest, so **Fit to Window** fits what you can see. Drag the panel's left edge to resize it. The menu bar and the toolbar are one header row, with the file and frame in its middle and the panel button (it replaces **Open menu**) at its right end. The frame buttons, the frame slider and **Playback** moved into a timeline under the image whose slider runs the full width, instead of 120 pixels, so a series of thousands of frames can be scrubbed; a single image has no timeline. **Playback** now holds only the step and the rate; **Export GIF…** left it, as **File → Export Animation…** (⌘G) opens the same dialog. The status line below it is plain text. The bars no longer blur the image behind them, which the browser had to redo on every repaint.

- **A flatter, quieter look.** Surfaces are flat tones split by thin lines, without gradients or glowing borders; the side panel's sections are a list rather than stacked cards, its tabs are underlined, and the toolbar buttons are a single set of drawn icons that stay quiet until you point at them. Labels are lighter, so section titles and values stand out.

- **Less repetition in the side panel.** **Off** no longer appears next to a switch that is off. In **Detector Geometry**, a value the metadata lacks is marked by an amber edge on its field, and the line above the form says why, instead of **Not in the metadata** under every row.

- **The start screen lists your recent files.** Up to five, with the folder each is in, under **Open file**, so reopening yesterday's data is one click.

- **The file browser is more compact.** The **Folders** column is hidden in a folder without subfolders, so the files get the full width; the location is a trail of folders you can click, with **Up** as an arrow in front of it; and the search and filters share one row.

- **The histogram's BG and FG labels no longer cover each other** when the two levels are close: they point away from each other, and drop to a second row only when both levels sit at one edge.

- **The status line shows the pixel under the mouse and only what needs attention.** X, Y, the value and the resolution of the pixel under the mouse now also appear in the status line, where they do not cover the pixels next to the cursor. On its right, **SERVER** was shown at all times to say the connection was fine; the badge now appears only as **OFFLINE** when the connection to the ALBIS server is lost, and **Versions** only when an update is available or the page needs a reload. The build info, with **Copy build info**, and the GitHub link are in **Help → About**.

- **ALBIS opens without the image jumping, and plots have one frame each.** The side panel's stored size and state are applied before the first paint, so the image no longer shrinks a moment after the window opens. The histogram, the ROI plots and the overview each kept a second box and border around the plot they draw, which made them read as a box in a box; only the plot's own frame is left. **Help → About** is half as tall: a shorter banner, the facts as a list instead of six boxes, the credits as a quiet line at the bottom, and **Copy build info** beside a GitHub logo button. The file name in the header uses the room it has; it was cut to about 21 characters however wide the window was.

- **The command palette lists your recent commands first and groups the rest.** Opened without typing, it shows the last five commands you ran from it under **Recent**, then the others under headings such as **File**, **View** and **Panel**, so you no longer read "File:" in front of every row. Typing still lists everything that matches, now with commands that start with what you typed, or have a word that does, above those that only contain it somewhere.

- **Settings is as tall as its tallest tab, no taller, and quieter.** The dialog had a fixed height that left half of the Viewer tab empty; it now fits its content and still keeps one height while you switch tabs. The footer no longer shows a standing "Edit values and click Save." (it shows only real messages: saving, saved, errors), and the config file's path is small print in the footer's left corner instead of the first line of the dialog.

### Fixed

- **Auto contrast gives a readable first view of sparse and diffraction frames.** A frame that is empty but for one bright feature (a row of pixels at 1000 counts on zeros, say) opened with BG 0 and FG 1, solid white: the bright pixels were taken for the summed gap values that auto contrast leaves out, and only the zeros remained. They are now left out only when the counts below them have a spread of their own, as real data under summed gap values does. The foreground also moved from the 99.9th to the 99.5th percentile, so the brightest 0.5% of the pixels, the Bragg spots, fall into ALBULA HDR's colour part and the background gets the grey ramp; a Pilatus frame whose background is a few counts opened near white with FG 156 and now opens with FG 37. A frame whose signal is under 5% of its pixels (it was 1%) takes the foreground from the signal alone.

- **Auto contrast leaves out the pixels in the pixel mask.** Gap pixels, defective pixels and pixels you masked yourself counted towards BG and FG like any other, so a few hot or broken pixels reading thousands of counts could set the foreground far above the real signal and leave the frame dark. They are not measurements, so auto contrast now ignores them whenever the frame has a pixel mask, whether or not **Apply mask** is on, and it is worked out again when the mask arrives or you change it. A frame without a mask gets the same levels as before.

## [0.44.0] - 2026-11-11

### Added

- **Resolution Rings can draw the rings of a calibrant, a metal or ice.** A new **Reference** menu under the ring list lists 22 materials: the line-position calibrants (Si, LaB6 and CeO2, after NIST SRM 640c, 660c and 674b; hover one to see which), the small-angle calibrants (silver behenate, tetradecanol, PBBA), metals (Al, Au, Ni, Pt), oxides, minerals and hexagonal ice. Choose one and its rings are drawn in magenta, solid and labelled with the material and hkl ("Al 111"), next to your own dashed rings. If the rings of a calibrant you measured fall on the drawn ones, the distance, energy and beam centre are right. Unexpected rings, from an aluminium window or a holder, say, can be named the same way. Only the rings that fall on the detector are drawn, at most 60, nearest the beam first. They do not count against the 16 rings of your own, **Clear** leaves them, and the image and GIF exports include them. The d-spacings come from pyFAI's calibrant library, the same source xrdPlanner uses.

- **Find bad pixels can mask by value.** A new rule, **Pixels with value**, takes every pixel that reads exactly a number you type, or that number or more, or that number or less. It covers what the surroundings-based search cannot: every pixel that counts zero in a flat-field image, every pixel at the overflow value, or everything above or below a cutoff. It is off until you tick it, and a pixel it takes is counted once, not also as hot or dead.

### Changed

- **The Detector Geometry section is calmer and lines up with Data Source.** Each value is one row, with its label on the left, and the paired X/Y values (pixel size, beam centre) share a row. A value the metadata lacks now says **Not in the metadata** under its own field, and the red error banner is a quiet amber line with an **Enter manually** button that switches the override on and puts the cursor in the first missing field. The read-only values are solid, no longer dashed, so they do not look broken. **Reset to metadata** appears only while a manual value is in use, and the hint about what the override does only while it is on and empty. The geometry file's folder button is the same drawn icon as in Data Source, with a clear button inside the field in place of the text **Clear**. None of the fields has a stepper any more, so the single values and the pairs line up. They are typed, as before.

- **Ice rings moved from a button to the top of the new Reference menu.** The **Ice rings** button copied the ten ice d-spacings into your ring list, where they took 10 of the 16 rings, could be dragged off their true radius, and went with **Clear**. As a reference, ice is labelled with hkl and drawn in its own colour, and your 16 rings stay yours. Choose **H₂O (ice Ih)**, directly under **None**. The Presets row is gone; **Clear** now sits next to **+ Add ring**. Ice rings you already added with the button stay in your list until you clear them.

### Fixed

- **The menu bar, toolbar and status bar no longer turn see-through while you work on the image.** When the mouse rested on the image, they faded to 70%, which let about a third of the frame through: a bright frame or the pixel mask's tint coloured them, and pixel values showed through the toolbar. They now stay opaque and stand back by dulling instead. The **Loading frame…** badge is also drawn above the rings, ROI and mask overlay instead of under them.

- **The pixel readout, resolution rings, peaks, pixel values and ROI stay visible over the pixel mask overlay.** The overlay that Edit on image and Find bad pixels draw on the image sat above all of them, so where pixels were tinted, which is where you are looking, they were covered by the tint. The overlay now sits right above the image and under everything else.

- **Edit on image takes a box over a whole EIGER2 16M frame.** An edit touching more than 16.7 million pixels, such as a box over all 18 million of an EIGER2 16M frame to mask everything and then unmask a region, stopped with an error, because the editor kept the pixels it changed in a JavaScript Set or Map, which holds no more than that. It now keeps them in a flag per pixel. Small edits on a large frame stay as quick as before: the overlay looks only at the part of the image that has edits and is on screen.

## [0.43.0] - 2026-11-09

The first release with an outside contributor: Lucas Wagner wrote the Min/Max Finder cutoffs and the clickable **Manual axes** tag. He worked with an AI coding agent that followed ALBIS's contributor guides, checks and review steps. Both pull requests arrived complete, with tests, translations and documentation, and needed only small fixes before merging.

### Added

- **The Min/Max Finder can ignore pixels below or above a value you choose.** Two new optional boxes, **Ignore below** and **Ignore above**, leave out pixels outside that range. Until now the Min list on a frame with many zeros was just the first of those zeros, so it could not tell you the lowest pixel that read anything. Enter 1 under **Ignore below** and it does. Left empty, nothing changes. The CSV export records the cutoffs it used.

### Changed

- **Click the "Manual axes" tag on an ROI plot to go back to automatic axes, and click again to return to the axes you had.** Scrolling on a plot pins its axes at once, and the only way back was the plot's settings. The tag now does it in one click and, while the axes are automatic, reads "Auto axes" so you can undo it; hovering over it says what a click does. Double-click or the settings forget the remembered axes.

### Fixed

- **The translations use one word for each technical term.** A detector frame was a "Frame" in one German message and a "Bild" (picture) in the next, and the same in Spanish, Italian, Portuguese, Swedish, Danish and Māori, so it was not clear when a message meant one frame of a stack and when the picture on screen. About 250 strings in twelve languages now follow the translation glossary, among them "frame", "series", "mask" and "mean". In German, Swedish and Danish a diffraction spot is now a Reflex / reflex / refleks, the crystallographers' word, rather than an optical reflection; Italian says "rivelatore" for detector throughout, and Māori uses "kopare" for mask where two labels said "folder".
- **Numbers in messages are grouped the way the interface language writes them.** A count like 5,000,000 followed the computer's region rather than the language chosen in ALBIS, so a German interface on an English PC showed 5,000,000 instead of 5.000.000, and an English one on a Swiss PC showed 5'000'000. Counts and values in messages, tooltips and the inspector now follow the interface language. Dates and times still follow the computer.
- **A sum of data from a detector on a 2θ arm, such as Diamond's I19-2, opens with its beam centre and rings in the right place.** Until now the sum showed the beam centre about 413 px off, no 2θ angle, and wrong resolution rings. The sum saved the detector's tilted panels but not the reference the file's beam centre and distance are measured against (the values at 2θ = 0), so ALBIS measured them against the tilted panels instead. The sum now keeps that reference and the 2θ arm with the panels. Sums made with earlier versions still open off-centre; make them again.
- **Fit to Window keeps the whole image clear of the menu bar, the toolbar, the footer and the side panel.** The bars and the panel float over the image, but Fit sized the image to the full window and centred it there, so a tall image ran under the menu bar and toolbar at the top and under the footer at the bottom. The image also ended a few pixels under the side panel, because Fit left out the gap between the panel and the window's edge. Fit now sizes and centres the image in the part of the window nothing covers, with a small margin to each bar and the panel. An opened file starts out fitted the same way.

## [0.42.4] - 2026-11-09

### Fixed

- **The background loading of ALBIS's file readers no longer holds up the window itself.** It began when the server started, while the browser was still loading the window. For as long as Python loads a reader's native code it can do nothing else, so on a slow machine the window waited for it. That happened on an Apple silicon Mac running the Intel build, whose first launch translates that code through Rosetta: 0.42.3's own release check timed out there, and 0.42.3 was not published. The readers now load once the window has its file list, while it waits for you to choose a file; the first file still opens without waiting for them.

## [0.42.3] - 2026-11-09

Tagged but not published: the Intel macOS build timed out fetching its start page under Rosetta, because the readers loaded in the background as the server started (see 0.42.4). Its changes ship in 0.42.4.

### Fixed

- **The first file you open shows that it is loading, and opens sooner.** The start screen now says "Loading file…" with a spinner from the moment a file is chosen until its image appears. Until now the start screen sat unchanged for several seconds, as if nothing had happened: the "Loading frame…" notice was hidden behind it, and only a word in the status bar showed that ALBIS was working. Some of that wait is gone too. ALBIS used to load its HDF5 and CBF/TIFF readers only when the first file needed them, which added a second or two to that file alone. It now loads them in the background as it starts, while you are still choosing a file. If a file fails to open, the start screen offers **Open file** again.
- **An image in a folder of thousands of files opens without a pause.** Opening a CBF, TIFF or EDF image took 0.75 s longer in a folder of 20,000 frames, on a local disk, before anything else happened, and the same again for every file auto-load picked up. ALBIS looks for the rest of the numbered series in that folder, and it looked up every file's full location on disk three times over; on the network storage beamlines keep their data on, each of those lookups is a round trip to the server. It now looks up the folder once, and the same folder takes 0.13 s.
- **An HDF5 file's pixel mask is read once when the file opens, not twice, and a file without one no longer puts a warning in the log.** ALBIS asked for the mask before it knew the file's shape, then again once it did. For a file with no mask, and for a file with several thresholds, it read twice. Each file without a mask also wrote a warning to the log users send with a bug report, though a file without a mask is normal. It is now logged at the debug level, like other routine answers.

## [0.42.2] - 2026-11-06

### Fixed

- **Messages no longer cover the status bar, and each one says why.** A notification now appears above the status bar at the bottom of the image instead of on top of it, where it hid the **SERVER** badge, **Versions** and **GitHub**, and it moves up while the **Versions** popover is open rather than covering it; it is opaque, so the status bar no longer shows through a red error. A failure now gives its cause on a second line ("Frame 3: Cannot reach the server…"), and a failed frame or file load has a **Retry** button. The same failure repeating, as during playback, stays one notification with a count (×12) instead of disappearing and coming back.
- **A failure is reported once, as a notification.** It used to appear in the notification and again in the status bar at the bottom left, where it stayed long after the notification had gone, until some other message replaced it. The status bar now says what ALBIS is doing (loading, exporting, **Ready**), and goes back to **Ready** after a failure.
- **When the server stops answering, ALBIS says so once.** Every request failed separately, so the image area filled with "Failed to load frame" while the actual cause, a faded **OFFLINE** badge, was easy to miss. ALBIS now shows one notice, "The ALBIS server is not responding. Retrying…", holds back the failures it causes, and says when it is connected again. It notices within about a second of the first failed request rather than at the next four-second check.

## [0.42.1] - 2026-11-06

### Added

- **A NeXus file's 2θ can be corrected.** For a file that places its detector on a 2θ arm, the **Detector 2θ (°)** field in **Data → Detector Geometry** now shows the file's angle, and with **Override manually** on it can be changed: ALBIS turns the detector about the file's own arm axis by the difference, as it already lets the file's beam centre and distance be corrected. Until now the field stayed empty and could not be edited for such files, with no word of why, although a wrong angle in the metadata is exactly what the override is for.

## [0.42.0] - 2026-11-06

### Added

- **NeXus files open, and a data file opened on its own finds its geometry.** ALBIS now opens `.nxs` files, as Diamond's Eiger beamlines write them (an NXmx master next to Odin's `_meta.h5` and `_000001.h5` files): all frames of the collection, with energy, detector distance, pixel size and beam centre read from the file. A data file opened directly, such as `_000001.h5`, or a DECTRIS `_data_000001.h5`, now takes those values from its collection's `.nxs`, `_master.h5` or `_meta.h5` in the same folder, so the resolution rings work without typing the geometry in. Until now ALBIS refused `.nxs` as "File not found" and showed a data file without any geometry, which a beamline scientist at Diamond I19-2 ran into straight away. `.nxs` is also offered in the file dialogs and registered by the installers on Windows, macOS and Linux, as an alternative handler only, since `.nxs` is also the extension of the NEXUS format used in phylogenetics.
- **A data file opened on its own gets its collection's pixel mask, and the file browser shows a NeXus collection as one entry.** Opening Odin's `_000001.h5` used to show the detector's gaps and dead pixels as data: the mask lives in the collection's `_meta.h5`, linked from its `.nxs`, and ALBIS looked only in the file itself. It now takes the mask from those files, as it already takes the geometry. In the file browser's series view, a collection with a `.nxs` is listed as that `.nxs` alone, marked with its number of data files, the way a DECTRIS `_master.h5` already stands for its `_data_` files; opening one data file gives only that file's share of the frames. A collection without a `.nxs` is listed as before.
- **Resolution rings are right for a detector on a 2θ arm.** At Diamond beamline I19-2 the Eiger sits on an arm swung to 20°, and its NeXus file states the beam centre the detector would have at 2θ = 0. ALBIS drew circles around that point, which on the tilted detector is itself at 20° 2θ, so every ring and every **d** under the cursor was wrong for such data; the real beam is 413 pixels away. ALBIS now places the detector by the file's chain of transformations, as DIALS does, and agrees with DIALS to within a billionth on the I19-2 data: the rings follow the tilted detector and the beam-centre cross marks where the beam meets it. The **Beam centre** and **Distance** fields keep the file's meaning (the centre at 2θ = 0, the distance along the arm). A data file opened on its own takes this from its `.nxs`; a detector square to the beam is unchanged. Rings on such a detector, and on the multi-panel PILATUS 12M at I23, can now be dragged to a new d-spacing as on a flat detector; they could not be grabbed at all before.
- **The detector's 2θ arm can be entered by hand.** **Data → Detector Geometry** has a new **Detector 2θ (°)** field, with the direction the arm swings on the image beside it, for files that do not describe their arm: CBF, TIFF and older DECTRIS masters. The rings, the cursor's **d**, the peak table and series sums then follow the tilted detector, exactly as for a NeXus file that describes the same arm. An older DECTRIS master records the angle but not the direction, which belongs to the beamline's arm; ALBIS shows the angle and applies it once you choose the direction.
- **ALBIS says when it could not read its config file.** A config file with a typing error, such as a trailing comma, made ALBIS start on its default settings and mention it only in the backend log, so an edit to `data.root` simply seemed to have no effect. ALBIS now shows a warning at startup and a note in **Settings**, under the file's path, giving the reason; saving from **Settings** replaces the file and the note goes.

### Changed

- **Zooming and panning no longer make the image jump.** Wheel zoom keeps the pixel under the cursor in place, the zoom slider and a typed zoom zoom about the middle of what you can see, and resizing the window or opening the side panel keeps the same spot in the middle (it used to keep the top-left corner). The image can be panned, zoomed in or out, until a narrow strip of it is left in the window, and no further, so it cannot get lost; that limit never pushes the image while you zoom, so zooming in on a corner stays on the corner. The overview in the View tab now outlines exactly what is in view: grabbing the outline after panning to an edge used to snap the view somewhere else, clicking it centres that spot, its corners zoom over the full zoom range (they stopped at 6×) in one step, and scrolling over it zooms. Behind this, the view is now one image point plus a zoom that every control reads and changes, where the minimap, the main view and window resizes each kept their own idea of it.
- **File → Open and the folder choosers now start in your data folder.** The system's file dialog opens in the data root set under **Settings → Data**, and from the second time on in the folder you last picked from, until ALBIS is restarted. Until now ALBIS never told the dialog where to start, so it opened wherever the system chose: on Linux the home folder or the dialog's Recent list, whatever the data root said, which is what a beamline scientist running the AppImage on Red Hat reported. This applies to every dialog ALBIS opens through the system (opening an image, flat field or geometry file, and choosing the autoload, export, series output, data or log folder) on Linux (zenity, kdialog or Tk), macOS and Windows.

### Fixed

- **Frames from a NeXus `.nxs` load twice as fast, and its gap pixels are recognised again.** Diamond's NeXus files declare their frames as 64-bit integers although the detector wrote 32-bit ones, so each frame of an Eiger2 4M crossed to the browser as 36 MB instead of 18 MB. Worse, ALBIS cannot tell a gap or defective pixel from a count in a 64-bit image, so the detector's gaps showed as four billion counts and pulled the statistics and colour scale with them. ALBIS now serves such frames in the type their source files hold, which loses nothing: no value can be larger than the source type allows.
- **On Linux, ALBIS is now offered for `.h5` and `.hdf5` files.** The desktop entry claimed the media type `application/x-hdf5`, which no standard Linux installation defines; Rocky 9 and Ubuntu 24.04 call these files `application/x-hdf`. So the file manager never listed ALBIS for an HDF5 file. It now claims `application/x-hdf`. Reinstall with `scripts/install_linux_appimage.sh` to pick this up.

## [0.41.0] - 2026-11-04

### Added

- **The update notice can switch itself off.** When ALBIS tells you at startup that a newer version is out, the notice now has a **Don't check for updates at startup** box. Tick it and close the notice, and ALBIS stops checking, exactly as unticking **Settings → Connection → Check for updates on startup** does; a message says where to turn it back on. Until now the notice gave no hint that it could be switched off at all. The box only appears in the notice ALBIS opens by itself, not when you choose **Help → Check for Updates**, and not where the environment sets the option.
- **The statistics count the pixels below BG, between BG and FG, and above FG.** Three rows under **Statistics and ROI** (**Below BG**, **BG to FG**, **Above FG**, each label naming the level, as in "BG 12 to FG 340") give the number and share of the counted pixels on each side of the levels set in **View → Histogram**, for the ROI while one is drawn and for the whole frame otherwise, with masked pixels left out as the rest of the statistics leave them out. They follow BG and FG as you drag them, and the ROI's **Export CSV** writes them with the levels. Until now, how much of a frame lay below or above the levels could only be guessed from the histogram. For integer data the counts cost two lookups per change, so they update live at any frame size; float images of more than two million pixels update once the levels stop moving.
- **Min/Max Finder: list the highest and lowest pixels of a frame.** A new **Min/Max Finder** section in the Analysis tab, under Peak Finder, and a new **General** group for it in **Settings → Tools**, since it serves any kind of work rather than diffraction, imaging or processing; hide it there like any other tool. **Find** lists the 1 to 1000 highest pixels (**Max**), the lowest (**Min**), or both in one table (**Both**), with position, value and, when the data has a pixel mask, the pixel's mask value. Each is marked with a square on the image, magenta for the highest and cyan for the lowest; pick rows to show them in green, several at once as in the Peak Finder. The list exports as CSV. The Peak Finder cannot do this: it looks for diffraction spots and drops lone spikes and neighbouring pixels on purpose, which are exactly what a hot pixel looks like. Masked and saturated pixels are left out unless **Include masked pixels** is ticked. When many pixels share the lowest or highest value, as 0 does on a frame with little signal, the section says how many rather than naming one of them.

### Changed

- **A new session starts with a Box ROI.** The ROI mode used to start on **Line ROI**; a box, with its statistics and profiles along X and Y, is what most sessions reach for first. **Line ROI**, **Circle ROI** and **Annulus ROI** are still one pick away in the same list.
- **The example data for the Getting started walk-through is one zip file.** Download `albis-example-data.zip`, unzip it and open the first image, instead of saving ten files one by one from GitHub or typing a command in a terminal.

### Fixed

- **A box ROI's profile no longer goes blank after the box is moved.** Panning or zooming a profile pins its axes (**Manual axes**), and the profiles along X and Y are plotted against the image's own pixel columns and rows. Moving the box to columns outside the pinned range left nothing to draw, and the plot showed an empty frame with no line, no axes and no hint, for every box on that side of the image. A pinned range that misses the profile entirely now gives way to the profile's own range; one that overlaps it still zooms as before.

## [0.40.0] - 2026-11-03

### Added

- **The File Inspector shows statistics and a chart for arrays of numbers.** Above the values, a numeric dataset of up to 2,000,000 values shows its minimum, maximum and mean, worked out over the whole dataset rather than the rows shown, and how many values are NaN or infinite. A one-dimensional array, such as the start time or image number of every frame, is also drawn as a line chart; point at it to read the index and value. A jump in the start times, a counter that resets or a single spike shows at a glance, where the table showed only the first rows.
- **Show in viewer, from the File Inspector.** A dataset that the **Dataset** list offers, such as a flat field or a second image stack found while browsing the file, has a **Show in viewer** button above its values; it opens the dataset exactly as picking it in the list does. The dataset already on show says **Shown in viewer**. Until now a dataset found in the tree had to be looked up again in the list.
- **Copy a path or a value from the File Inspector.** The path above the details is a breadcrumb: click any group in it to go back up to it, or the copy button beside it to put the whole path on the clipboard. A dataset holding one value has a **Copy value** button next to **View as JSON**. Both work over a plain-HTTP connection to another machine too.

### Changed

- **The File Inspector shows a single value right in the tree, and names text as `string`.** A NeXus master keeps most of its metadata in fields that hold one value, such as `definition`, `program_name` or a detector's `count_time`. The tree showed only `object` beside them, which says nothing; it now shows the value itself, with its unit (`NXmx`, `0.001 s`, `12.4 keV`), and the whole value as a tooltip. Such a field's shape reads `scalar` instead of blank, and its type `string` instead of `object`, in the details and in the HTTP API.
- **The File Inspector's details are compact.** Type, shape, data type and unit read as one line under the path (`dataset · 40000 · float64 · s`), with a group's NeXus class (`group · NXdetector`) and a link's target on it too, where they used to take a labelled row each, with `-` for what an entry lacks; hover over a part for its name, and screen readers read each with its name. The value comes next. Other attributes follow under a small "Attributes · 2" label, each name beside its value, and a unit or NeXus class already on the summary line is not repeated; for most datasets, whose only attribute is their unit, the block is gone. Nothing is shown until an entry is selected, where there used to be an empty box, and **Open in new tab** is now **View as JSON**, which is what it opens.
- **Long values in the File Inspector stay in their own box.** An attribute too long to sit beside its name, such as a detector configuration stored as text, shows under its name in a box of about six lines that scrolls on its own, with JSON indented. Until now such a value wrapped right-aligned and stretched the panel by dozens of lines.
- **Links in the File Inspector lead somewhere.** Clicking a link, such as a master file's `start_time` or `data_000001`, showed only the name of the file and path it points to. It now shows what is there, read from the linked file, with the link's target on the summary line; a link to a group opens like a group. A link whose file is missing says so and still shows where it points.
- **Searching the File Inspector takes you to what you found.** While a search has results, they take the tree's place instead of squeezing in above it as a third small scrolling box. Each result shows its name first, in bold, with the group it is in after it, and the text you typed highlighted. Picking one brings the tree back with the groups above the entry open and the entry selected and in view; until now only its details loaded, while the tree kept the previous entry highlighted. Click the search field to see the results again.
- **The File Inspector works from the keyboard.** Tab into the tree, then ↑ and ↓ move between entries, → opens a group and steps into it, ← closes it or goes back to the parent, Home and End jump to the first and last entry, and Enter shows the details. From the search field, ↓ moves into the results, Enter picks one and Esc clears the search. Until now only groups could be focused, through their small arrow, so a dataset or link could not be reached without a mouse; screen readers also hear the tree as a tree, with each entry's level and whether it is open.
- **Clicking an open group in the File Inspector selects it instead of closing it.** Every click on a group's row opened or closed it, so reading the attributes of an open group meant collapsing it first. A click now selects the group and opens it if it is closed; a second click closes it, and the arrow in front of it still opens and closes it without selecting.
- **The File Inspector's tree marks each entry as a group, dataset or link,** so the column on the right no longer repeats "group", and it can be dragged taller by its bottom-right corner.
- **The File Inspector's status line names the open file.** It used to say "Loaded group" or "Loaded dataset" after every click, repeating what had just been done; it now names the file, and speaks up only while loading, after a search, or when something fails.
- **The User Guide explains the File Inspector in a section of its own, with a picture.** **Look inside an HDF5 file**, under *Open your data*, says in four points how to browse, search, read and take values elsewhere, and keeps links, keys and other details in a box that opens on demand.

### Fixed

- **A File Inspector entry that cannot be read no longer empties the tree.** The whole tree was replaced by "Failed to load node", so one broken entry cost the user their place in the file; now only the details say so.
- **In the File Inspector, entries without children line up with the groups beside them.** Datasets and links sat one column to the left of their sibling groups, so they looked as if they belonged to the level above. A long link target no longer squeezes the name; it is shortened, and shown in full as a tooltip.

## [0.39.1] - 2026-11-01

### Fixed

- **The log file no longer gains a line every second while the handoff queue answers with an error.** Since 0.39.0, each failed poll of the queue another program uses to have ALBIS open a file wrote a warning to the log, once a second for as long as the failure lasted; 0.38.1 and earlier asked again on the next poll without a word. They do so again, and a backend that cannot be reached at all is still logged.
- **Combine Frames writes "every 2nd frame", not "every 2th frame".** With a frame step, the description saved in the TIFF header read "every 2th frame", "every 3th frame" and so on; it now uses the right ending for every step, 21st and 111th included.

## [0.39.0] - 2026-11-01

### Changed

- **When saving the known detectors, Settings or a pixel mask fails, or a command on the Detector tab does, ALBIS says why, in your language.** The known-detectors list, the Pixel Mask section and the Detector tab showed only `HTTP 500` (the Detector tab the browser's English `Failed to fetch` when ALBIS's own server could not be reached), and a failed Settings save without a reason from the server showed `Save failed (500)`. All now show the server's own reason when it gives one (a full disk, a value out of range), or a translated message that says whether the server, the network or the request failed.
- **Behind the scenes, ALBIS was reorganised to be easier to read and change, for people and AI assistants alike; nothing is meant to look or work differently.** The main script shrank from about 5,700 to 3,550 lines, and the 9,200-line stylesheet became seventeen files named by what they style. Every request to the server now goes through one place that reports failures the same way, and the parts of the viewer reach each other through one registry instead of over a hundred forwarding functions (decisions 0005 and 0006). A new automated check, `npm run ui:live`, drives ALBIS against simulated SIMPLON and JUNGFRAUJOCH sources, the Remote Stream API and folder watch, and `docs/LIVE_TEST_PLAN.md` describes it together with a session on a real detector. The changes were checked against simulated sources and a real PILATUS4, but they touch most of the frontend: anything that behaves differently from 0.38.1 is a bug, please report it.

## [0.38.1] - 2026-10-30

### Fixed

- **On Windows, files and folders with umlauts or other special characters open from the system's file dialog.** Picking `a¦b.tiff`, or any file under a folder such as `Jürg`, opened ALBIS's own file browser instead of the image: the chosen path reached ALBIS garbled and was taken for a file that does not exist. Reported by Benjamin Luethi.
- **On Linux, a file with a name in a foreign encoding no longer empties the file browser.** A name stored in bytes that are not UTF-8 — `a¦b.tiff` copied from Windows or out of an old archive, or from a share mounted with another character set — made the whole folder listing fail, so the dialog showed no folders and no files at all. Such a file is now left out, the rest of the folder is listed, and the log names the file so it can be renamed.
- **An HDF5 dataset whose name holds Greek, Japanese or other non-Latin characters saves as CSV.** The download failed with a server error, because the name went into the download header as it was; a `"` in the name broke the header too. Downloads now carry the real name the way browsers expect it.
- **The log file is written as UTF-8 on Windows too.** A file name with characters outside the Windows code page lost its log entry, and **View Log** showed umlauts and other accented letters as `�`.

## [0.38.0] - 2026-10-30

### Added

- **The User Guide starts with a walk-through and has pictures.** **Getting started** takes a newcomer from opening a file to saving a picture in eight steps, on ten images of an insulin crystal from the ALBIS repository, and names the parts of the window on an annotated picture. Every section shows the controls it describes; the sections are grouped into everyday tasks, specialised tools and reference, task sections open with their steps in short, and the detail only some readers need, such as what an exported header keeps, folds away. A glossary explains the terms the guide uses, from BG and FG to threshold. Until now the guide named buttons and panels it never showed, which left a first-time reader searching the screen for them.
- **Help points newcomers to the walk-through.** Help (F1) links to the User Guide's Getting started from its "New here?" box and at the end of the Quick start, which led to the section on opening files.

### Changed

- **One Auto toggle for contrast.** The Auto Contrast button and the Auto checkbox beside it, which switched the same thing, are one **Auto** button under the histogram, lit while the contrast follows every frame; click it to switch it off or on, and typing a level or dragging a marker still switches it off. Background and foreground share the rest of the row, so the foreground field is no longer cut off at the panel's edge. The mask colours' Auto at the end of their row is now **Reset colours**, shown only once a colour has been changed.
- **The menu bar, toolbar and status bar stay legible over the image.** They are frosted like the side panel and nearly opaque, and when idle they fade to 70% instead of about 40%, so their buttons read over a bright frame too. Safari before version 18 now blurs them as well.
- **BG and FG labels on the histogram** sit on a small dark backing, readable over the bars.
- **Export dialogs no longer show information as input boxes.** In Export Image, Export Animation and Convert Dataset, what is being exported is a plain line under the title, and the size of the result sits in the footer beside the Export button, instead of both in boxes that looked like fields to type in.
- **Settings keep one size and line up.** The dialog no longer grows when you open the Connection tab, fields beside one with a hint under it sit on the same line instead of 10px lower, and "Edit values and click Save" and the save messages sit in the footer beside Cancel and Save. In the backend log, Close is an ordinary button beside the other two instead of a blue one.
- **One keyboard focus ring everywhere.** Every control shows the same blue ring when reached with the keyboard, where those without one of their own showed each browser's default: Chrome's, Safari's and Firefox's all differ. The metadata search field is named for screen readers, not only by its placeholder.
- **Section chevrons are drawn by ALBIS,** the same as the dropdowns': larger, and the same in every browser, where the ▾ character came from whichever font had one. Corners follow three sizes throughout, and text five: the few labels set at 10.5, 11.5 or 12.5px, most of them in the Detector tab, grow half a pixel to the nearest step.
- **Sliders and number spinners look the same in every browser.** The frame and zoom sliders are drawn by ALBIS: a thin track filled in blue up to a light thumb, instead of Firefox's and Safari's grey, heavy ones. Number fields, from background and foreground to the frame number, ring d-spacings and settings, have slim up and down chevrons in place of the browser's spinner, which Firefox does not let a page restyle; they step, repeat when held and notify exactly as before, and the arrow keys still step a field. Touch screens show no spinner, as before.
- **Checkboxes and dropdowns match the dark interface.** Checkboxes are drawn by ALBIS, the same in every browser: a clearly outlined box, filled in ALBIS's blue when ticked, where some browsers' dark boxes all but disappeared unticked; scrollbars and the lists dropdowns open are dark as well. Dropdowns draw the same chevron in every browser, where Firefox, Chrome and Safari each drew their own. With Windows High Contrast on, the browser's own sliders, spinners and dropdowns come back.
- **Edge handles on a box ROI and the overview.** A box ROI has a handle at the middle of each side besides its corners: dragging one moves that side only. The view box in the View tab's overview has them too, resizing the view from the opposite side.
- **ROI plots start at a readable size.** The line profile, the X and Y profiles of a box and the ROI histogram open 220px tall instead of 120px, so a profile can be read without resizing it first; the corner handle still resizes each.
- **The zoom slider is logarithmic.** Each doubling of the zoom takes the same length of track, so the zooms most images are viewed at have room: 0.9x of a 1 Mpx frame sits at about 40% of the slider instead of 2%, where nearly all the track went to zooms above 10x. Dragging it zooms smoothly; with the slider focused, each arrow key press zooms by about a fifth and Page Up and Page Down double or halve it, where an arrow press used to change it by 0.01x.

### Fixed

- **The cursor readout moves clear of the magnifier as it appears.** Pressing Z without moving the mouse left the readout half under the lens until the mouse moved, because the readout was placed only on a mouse move; it now moves aside as soon as the lens shows, goes or changes size.
- **Export Animation names the Peak Finder by its name.** With no overlay to include, the dialog said to switch on "the spot finder", a tool the Analysis tab calls **Peak Finder**, so the hint pointed at nothing a reader could find; it now names **Resolution Rings** and the **Peak Finder** as the panel does, in every language.
- **Menus are no longer see-through.** The File, Settings and Help menus are frosted like the bars they open from; the toolbar under a menu read through it.
- **Dialogs open above the collapsed panel's Open menu button,** which showed over a dialog's top-right corner on narrower windows.
- **The file browser's columns line up.** In Details view, Type, Modified and Size each sat further right of their heading than the last; they now sit under their headings at the right, with the name taking the width to spare.
- **The arrow keys stay on the panel tabs that are shown.** Without a detector connected, the right arrow on Analysis moved to the hidden Detector tab and its empty panel, and keyboard focus was lost; the arrows, Home and End now go through the visible tabs only.
- **The File menu no longer looks pressed when closed.** It was highlighted from the moment ALBIS opened, and whichever menu was opened last stayed highlighted after it closed; a menu name now lights up only while its menu is open.
- **Running from a clone inside a container, the update notice says `git pull`.** In a devcontainer, a Codespace or a CI job, ALBIS took itself for the Docker image and offered `docker pull` for an image that was never run there. A git checkout now counts as running from source wherever it runs; the published image still says `docker pull`.

## [0.37.0] - 2026-10-29

### Added

- **Two more inpainting methods.** **Interpolate along edges** fills small holes like Interpolate, but across a wide gap (6 pixels or more) compares the pixels beyond its two sides, finds the slope where they match and fills along it: an edge crossing a module gap at an angle carries on through it instead of turning into a blurred step, and a wide gap no longer fills as stripes. **Nearest value** gives each hole the value of the nearer side of its gap: sharp and never blurred. Both are in the Analysis tab's Inpainting method menu and in exports, where each file's header names the method; the viewer and the exports fill identically.
- **Poisson noise for inpainted pixels.** **Add Poisson noise** under Inpainting makes the filled pixels as noisy as the measured ones, so a filled gap no longer stands out as smooth: each filled value is taken as the expected count and replaced by a Poisson-distributed one, drawn in raw counts also after flatfield correction, on either scale. The same frame always gets the same noise, in the image and in exports, and each frame of a series different noise. Off by default; exported files say the noise was added.

### Fixed

- **ALBIS claims its file extensions on macOS, not only their types.** Another viewer can declare a file type of its own for `.h5`, `.cbf`, `.tif` or `.edf` (ALBULA does), and on a Mac where that declaration wins, files would carry its type and ALBIS would no longer be offered for them. ALBIS now also claims `.h5`, `.hdf5`, `.cbf` and `.edf` by extension, still as an alternative that never takes the default by itself.
- **Background and foreground take the value typed.** A value typed into either field was clamped to the frame's own minimum and maximum, so a fixed range across a series, or a foreground above anything in the current frame, could not be set. Only the order is kept now, background below foreground; a level outside the frame's range sits at the histogram's edge, its label saying where it is.

## [0.36.1] - 2026-10-28

### Changed

- **Inpainting is faster in exports.** Filling a 1 Mpx frame's gaps and defective pixels takes about half the time, with identical results. A whole Convert Dataset export with flatfield and inpainting gains 15–30% on machines that convert one to four frames at a time; on machines with more cores, reading and writing files sets the pace.
- **Stepping through frames and live view are quicker.** The statistics, histogram and auto contrast of a new frame take 5 ms instead of 22 ms for a 1 Mpx frame, and 30 ms instead of 100 ms for a 4M one, with identical results: for whole-number data, ALBIS now counts each value once instead of working pixel by pixel.
- **Flatfield and inpainting in the viewer take about 40% less time** per frame, with identical images: 29 → 18 ms for a 1 Mpx frame with both on, 147 → 85 ms for a 4M one. Playback and live view with them switched on keep up at higher speeds.
- **Playback starts at 5 fps** instead of 1 fps, and goes up to 30 fps instead of 10, now that frames step quickly enough for it. A speed the machine cannot keep up with only becomes a ceiling: playback waits for a frame still loading.
- **Exports on Apple silicon use only its performance cores.** A Mac with 4 performance and 4 efficiency cores now converts on 4 cores instead of 6, just as fast, leaving more room for the viewer, live data and detector control while an export runs.

## [0.36.0] - 2026-10-28

### Added

- **Linux arm64 builds.** Releases now include an AppImage, an AppImage bundle and a tarball for 64-bit ARM Linux (`aarch64`), such as the NVIDIA DGX Spark. Like the x86_64 build, they need glibc 2.28 or newer, and every release is started on Rocky Linux 8 and 9 and Ubuntu 22.04 and 24.04 before it is published. Update checks on an arm64 machine offer the arm64 AppImage.
- **Full duty cycle in detector control.** A chain between **Frame time** and **Count time** keeps the two linked: the count time fills the frame time but for the detector's readout. Linked, a typed count time moves the frame time along and a typed frame time takes the count time with it. The chain shows linked only while the detector really is at full duty cycle, so a shorter count time set elsewhere reads as **Independent**; clicking it stretches the count time to fill the frame time again. On by default, remembered per browser, and shown where the detector reports its readout time. The timing line says "full duty cycle", or the duty cycle in percent.
- **Unsigned 16- or 32-bit TIFF exports.** **Convert Dataset** has a **Data type** choice for TIFF: **Automatic** (as before), **Unsigned 16-bit** or **Unsigned 32-bit**, for software that needs a fixed type. Unsigned has no -1 or -2: gaps, bad and saturated pixels become the type's highest value, the DECTRIS convention, and counts that do not fit are clipped one below it, never wrapped around. The dialog warns beforehand when the data is wider than 16 bits, the export says how many pixels were clipped, and each file's header states the type, the marker and the clipped pixels, with its count cutoff lowered so a clipped pixel reads as overloaded. CBF stays signed 32-bit.
- **Convert Dataset says what it will write.** Before an export, the progress bar states how many files of which type it will write, about how large, and the name template they are read back with ("Writes 2000 TIFF files · Unsigned 16-bit · ≈ 4.0 GB · img_th2_?????.tiff"). The source line names the frame open, and the dialog's explanations sit behind (?) buttons, with only warnings and reasons left in sight.
- **JUNGFRAU automatic pedestals** in the detector panel, where the detector offers `auto_pedestals`.
- **More in the log.** Exports and Combine Frames log their source, destination and options when they start, and the files written, the time taken and any clipped pixels when they end. Startup states the ALBIS version, install, Python, OS and architecture. A polled endpoint that keeps failing, such as an unreachable detector, is logged once, with its recovery, instead of every second, and a Remote Stream source is logged when it starts sending.

### Changed

- **Convert Dataset is about five times faster** with flatfield and inpainting: 2000 projections of 1 Mpx take under 30 s instead of about 2.5 min on an M-series Mac, with identical files. Frames are converted side by side, within a memory budget so a 16M detector does not fill the machine's memory, and two cores stay free for the viewer and live data. A TIFF export the disk cannot hold is refused before its first file, and a cancelled or failed export leaves no files after the last one it reports.
- **Saturated pixels are white on ALBULA HDR**, as ALBULA draws them, and its gaps stay black.
- **One aligned log layout**, on the console and in the log files, for ALBIS, the launcher and the web server alike. Each request is logged once, and the interface's routine polling is left out.
- **The default output folder of Convert Dataset is named after the series**, not the frame open: `img_th2_export`, not `img_th2_01999_export`.
- Dependencies: fastapi 0.162.0, starlette 1.10.0 and certifi 2026.10.23. None changes behaviour.

### Fixed

- **Convert Dataset opens afresh after an export**, with Start Export instead of the last export's Open Image.
- **A frame too large for the GPU says so.** A JUNGFRAU 16M frame stored module-stacked (1030 × 16448 px) exceeds the texture limit of most GPUs; the canvas stayed black under a "Ready" status. It now raises an error naming the frame size and the limit.

## [0.35.0] - 2026-10-26

### Added

- **Beta: pixel masks.** A new **Data → Pixel Mask** section shows the pixel mask ALBIS applies -- always the open data's own -- where it came from and what it masks: gaps, defective and other pixels. **Save as HDF5** and **Save as TIFF** download the mask in use, with every pixel's reason bits kept; a saved HDF5 mask is used again by opening it like any data. **Send to detector…** replaces a detector's mask with it, after a confirmation that counts the pixels masked, unmasked and changed. Sending only works while the detector is idle and refuses a mask of another size. The detector's previous mask is first saved to `masks/backups/` in the data folder, and **Restore** on the Detector tab sends it back. Afterwards the mask is read back from the detector to confirm the write. With detector control on, the Detector tab gets a **Pixel Mask** section for the detector itself: **Open in ALBIS** saves its mask as an HDF5 file in `masks/` and opens it. **Edit on image** masks and unmasks pixels by hand on the image, with a pixel brush, a box, a polygon or a circle. Alt switches between masking and unmasking, Space pans, and every stroke can be undone. Changed pixels are marked while editing, and the section counts them until **Discard edits**. **Find bad pixels…** finds hot, dead and cold pixels in the image shown, each judged against its 32 × 32 pixel neighbourhood, circles them, and adds them to the mask in one step. **Send to detector…** sends to the Detector tab's detector, or to the one the SIMPLON monitor shows. **Clear…** on the Detector tab unmasks everything on the detector except its module gaps. Off by default: switch it on under **Settings → Tools → Beta: pixel masks**.

### Fixed

- **The SIMPLON monitor shows a detector's new pixel mask.** The live view fetched the detector's mask once and kept it, so a mask changed on the detector -- by Pixel Mask's Send or Clear, or by other software -- still showed on every image that followed. It now fetches the mask again with each new series, and at once after a write from ALBIS.
- **A SIMPLON monitor without an image yet answers "no frame".** Its "no image" reply (HTTP 204) was taken for an image and failed to decode, logged as a server error on every poll until the first series.
- **A summed series keeps its gaps and saturation.** Two or more 32-bit frames were always summed into 64-bit integers, and with Apply mask on, the gap marker then made the viewer read the result as floating point: saturated pixels were not marked and gaps not recognised. The sum's type now follows the range its values actually reach.
- **ALBULA HDR offers black among its mask colour choices.** Its colour map is white at both ends, so the mask colour menu offered white twice. A map whose ends look alike now offers the colour least like the other two instead: black on ALBULA HDR.
- **The start screen no longer flashes the remote hint.** The Open file button briefly showed the hint for a remote ALBIS (drop files to upload) before a local one swapped in its shortcut. It now appears once the backend answers, with the hint that fits.
- **An empty section summary no longer shows as a small bar** in a section's title.

### Changed

- Dependencies: fastapi 0.148.0, starlette 1.9.0, tifffile 2026.10.15 and dectris-compression 0.4.0, and on the development side black 26.10.1, eslint 10.13.0, jsdom 30.1.3 and vitest 5.0.5. None changes behaviour.

## [0.34.1] - 2026-10-22

### Changed

- **The mask switches moved to the Histogram section, and the mask colours became the key.** Apply mask and Mask saturated decide which pixels count as values, so they sit with the colour map and BG/FG at the end of the Histogram section instead of under View → Advanced view controls, which is gone. The mask colours' key under the colour bar and the colour pickers showed the same three colours twice; they are now one row of chips, one per class, dimmed when no such pixel is in the image. A chip opens a small popover instead of the system's full colour picker: colours that stand out, the colour map's own low end, middle and high end — to make a class blend in, gaps into the background say — and Auto. A colour that blends in is labelled so, not refused.
- **ALBULA HDR heads the colour map list.** It is the default and the one most users pick; it sat second, under Heat.
- **Pixel values is a toolbar button.** **123**, beside the magnifier — both are for looking at pixels up close — and **View: Pixel Values On/Off** in the command palette.

### Fixed

- **Mask saturated can be switched on a TIFF or CBF.** It was checked against the saturation value before the frame's statistics, which carry that value, were computed, so it stayed disabled and unticked while saturated pixels were already being masked.

### Removed

- **Make one from frames… in the Flatfield section.** It only opened Combine Frames, a few sections further down the same tab, with Mean, every frame, one image and TIFF chosen. Combine Frames is set up the same way by hand, and **Use as flat** there still turns its result into the flat in one click.

## [0.34.0] - 2026-10-22

### Security

- **certifi 2026.10.19.** The certificate bundle ALBIS uses for HTTPS — the update check and download, the SIMPLON and JUNGFRAUJOCH connections over TLS — trusted emSign root certificates whose intermediate CA keys were compromised ([GHSA-6q48-6c7w-9gw2](https://github.com/advisories/GHSA-6q48-6c7w-9gw2)). 2026.10.19 removes them.

### Added

- **The histogram's colour bar is a contrast window.** Drag it to move the BG–FG range along the values while keeping its width, scroll on it to widen or narrow the range around its centre, and double-click it for Auto Contrast. It follows the histogram's linear or log axis, and stops at its ends.
- **A key for the mask colours.** Under the colour bar, a swatch for each mask colour on screen — Gap, Defective, Saturated — so a marker is not taken for a value on the scale.

### Fixed

- **A narrow contrast window on a float image is drawn as the colour bar shows it.** The image's GPU renderer treated any BG–FG window narrower than 1.0 as 1.0 wide, a floor meant for integer counts. On a float frame — a flatfield, a transmission, a mean — whose window is a fraction of a unit, values were squeezed onto part of the colour map: with BG 0.608 and FG 0.730 on Heat, a pixel of 1.0 was drawn red while the colour bar and histogram put it above FG, in white. The shader now uses the window's own width, as the colour bar, the canvas renderer and the exports always did.
- **The histogram's colour bar fills its width on high-resolution displays.** It was drawn at the CSS size into a canvas sized in device pixels, so on a Retina screen only its left half showed, and its colours no longer lined up with the BG and FG markers above it.

### Changed

- **Mask colours are chosen per colour map.** Gaps, defective and saturated pixels were always black, dark blue and teal, whatever the colour map; on Viridis the dark blue and the teal sat on the scale itself, and on Grey Scale black gaps looked like the lowest values. Each colour is now kept where it stands clear of every colour the map produces (CIE ΔE ≥ 30) and otherwise replaced by the candidate farthest from the map and from the other two: on Viridis gaps stay black and defective and saturated pixels turn magenta and red, on Grey Scale gaps turn magenta. ALBULA HDR keeps its black gaps, as ALBULA draws them, and its saturated pixels turn magenta. The image, the magnifier and PNG and GIF exports all use them. **Mask colours** in View → Advanced view controls sets any of them by hand, remembered in the browser; **Auto** goes back.

## [0.33.1] - 2026-10-22

### Fixed

- **ALBIS no longer stops itself while a tab is open in the background.** The automatic stop (`launcher.idle_shutdown_min`, 15 minutes) went by how often tabs asked the server something, expecting at least once a minute. On macOS, App Nap and the browser's own throttling silenced a Firefox window left behind other apps for a quarter of an hour, and ALBIS stopped under two open tabs. Each tab now holds a WebSocket to `/api/presence` while it is open: throttling slows a page but does not close its connections, so the countdown only runs once no tab is connected at all. The server sends no keepalive pings on it, which a throttled tab could answer too late.
- **On macOS, a stopped ALBIS leaves the Dock and the menu bar.** When its server stopped — the automatic stop, File → Quit ALBIS, a crash — the app stayed in the Dock and the menu bar looking alive while its address no longer answered, until it was quit and opened again. It now quits with its server.

## [0.33.0] - 2026-10-21

### Added

- **As many resolution rings as you need.** Resolution Rings had exactly three fields. They are now a list: **+ Add ring** adds one, **×** removes one, up to 16, sorted by d when you leave the list, and a field that holds no d-spacing is marked and left out. **Ice rings** adds the ten d-spacings of hexagonal ice (3.897 to 1.721 Å), and **Clear** removes every ring. The rings are remembered in the browser instead of returning to 1.0, 3.67 and 11.01 each session, travel to a new window as before, and can still be dragged on the image.
- **Show only the tools you use.** The Analysis tab holds tools for different work — Resolution Rings and Peak Finder for diffraction, Flatfield and Inpainting for imaging, Combine Frames for processing — and showing all of them crowds it for anyone doing one. A new **Settings → Tools** page chooses which the tab shows, with **Diffraction**, **Imaging** and **Everything** as quick choices; Statistics and ROI is always shown. A hidden tool is switched off, so nothing acts on the image out of sight. While any is hidden, the bottom of the Analysis tab says how many, with **Customise…** to bring them back (also **Analysis: Customise…** in the command palette), and a hidden tool's commands leave the palette with it. Stored as `ui.hidden_tools` (also `ALBIS_UI_HIDDEN_TOOLS`), a list of the tools hidden rather than shown, so a tool added later appears unless someone hid it, and a facility can ship ALBIS set up for one kind of station.

### Changed

- **The Detector tab's switch moved to Settings → Tools**, next to the other choices about what ALBIS shows; it was under Settings → Viewer. The `ui.detector_control` key is unchanged.

- **Series Operations is now Combine Frames, in the Analysis tab.** It moved from Data, which is about where images come from, to Analysis, next to the Flatfield section it often feeds. Its one **Mode** list (all frames, chunks of N, every Nth frame, a range in chunks) mixed two questions, so it is now two: which frames — **All frames** or a **Range**, and **Use every** N — and how many images — **One image** or **One image per N frames**. Every earlier mode is one setting of these, and a range can now be thinned to every Nth frame, or combined into one image without setting a chunk size at least as long as the range. **Format** moved to the Output card. The backend takes this as `mode: "frames"` with `frame_step` and `group_size` on `POST /api/analysis/series-sum/start`; the older modes keep working.
- **Normalisation is gone from the interface.** Its options — a reference frame, a scalar, a TIFF — each divided every frame by the same value before combining, which gives the image that dividing the result does; the **Flatfield** section does that for any image, with masking, a 5 % floor, Counts or Transmission scale and inpainting. Without it, a sum of whole counts is written as whole counts again rather than always as 32-bit floats.
- **A flat from many frames in two clicks.** **Make one from frames…** in the Flatfield section opens Combine Frames set to average every frame into one TIFF, and **Use as flat** next to Start makes a single TIFF result the flat.

### Deprecated

- `normalize_method`, `normalize_frame`, `normalize_scalar` and `normalize_image` on `POST /api/analysis/series-sum/start`. They keep working and now log a warning; combine without them and apply a flatfield to the result instead. They may be removed in 1.0.0.

### Fixed

- **Combining unsigned TIFF or CBF frames keeps their gaps as gaps.** With **Apply mask** on, only negative values (-1, -2) were recognised as masked pixels, which is how signed data marks them. Unsigned frames — a 16-bit TIFF, say — mark a gap with the type's maximum, and that was combined as a count: a mean of 65535s came out as 65535.0, which the viewer took for a bright pixel, so the gap counted for nothing in the statistics and Inpainting had nothing to fill. The maximum is now masked like -1, and the result carries ALBIS's own gap marker: -1 in a mean or median, the type's maximum in a sum.
- **The ALBIS wordmark no longer flickers on start.** For the first moment the start screen showed "ALBIS" in a fallback font, then redrew it in Michroma, so the word visibly changed shape. Both bundled fonts are now preloaded with the page, and the wordmark waits for Michroma instead of being drawn in a fallback first.

## [0.32.0] - 2026-10-20

### Added

- **File → Quit ALBIS, and an automatic stop.** ALBIS runs as a server behind its browser tab, and on Windows and Linux there was no way to stop it short of Task Manager: closing the tab left it holding its memory and, on Windows, its open HDF5 files locked. **File → Quit ALBIS** (also **ALBIS: Quit** in the command palette) stops it, asking first only while a conversion, an export, a series sum or a live watch is running, and the tab then says ALBIS has stopped. ALBIS also stops by itself 15 minutes after the last tab closed (`launcher.idle_shutdown_min`, `0` to keep it running), unless a conversion or series sum is still writing. Both only for ALBIS started by its launcher on this computer: `/api/health` reports `can_quit`, and `POST /api/quit` refuses a server bound to the network or one without the launcher (the Docker image), as the idle stop never runs there. No keyboard shortcut: Ctrl+Q quits Firefox on Windows and Linux. Suggested by Benj.

### Fixed

- **An upload that stops short is refused instead of kept.** A detector file picked in the browser while it was still being written or copied arrived cut off — 564 MB of a 2.7 GB HDF5 file — and was saved as if complete, so it could not be opened, and every retry reopened that broken copy because a file of that name was already there. The browser now sends the file's size with the upload, and the server discards a body that does not match it, or an HDF5 file shorter than its own header says, with a message to wait until the file is finished and upload it again. A file already on the server is reused only when it is at the upload's target, the same size and complete (`GET /api/upload/existing`), no longer by name anywhere below the folder. When an upload is refused, the status bar now says why. Reported by Filippo.

## [0.31.0] - 2026-10-18

### Fixed

- **The file list can no longer hang on "Loading file list…".** In Firefox, opening a file (⌘O or File → Open) could leave the Data source section loading forever: the listing's response arrived at the server's end but never completed in the browser, which points to a response-filtering browser extension. The listing now gives up after 20 s and says it could not load the file list, and the file still opens; the request timeout now covers a response's body, not only its headers. Only the newest listing updates the section, so an older, slower one cannot leave it loading.

### Added

- **A magnifier.** Hold **Z** and a round lens at the mouse shows the pixels under it enlarged, drawn from the data rather than the screen, so each pixel is a crisp square even with the whole detector on screen. The wheel changes its magnification (2×–32×) and Shift+wheel its size, both remembered; the toolbar's 🔍 or **View: Magnifier On/Off** in the command palette keeps it on. It uses the image's colour map, contrast and mask colours, follows flatfield correction and inpainting, outlines the pixel under the mouse, prints the pixel values in it from 16-pixel cells on, larger than the image's and each sized to fit its cell (with **Pixel values** on), moves the value readout out of its way, and never appears in exports. A click on the image hands keyboard focus back from the side panel, so Z works right after using a panel control. (Z rather than M, which already folds the side panel.)

## [0.30.1] - 2026-10-16

### Fixed

- **Pixel values follow flatfield correction and inpainting.** The numbers drawn on the pixels when zoomed in, and in PNG and GIF exports with pixel values, still showed the measured data while the image, contrast and statistics were corrected. They now show the values as drawn — corrected, and filled where inpainting filled a pixel — while gap, defective and saturated markers still come from the measured data. The readout under the cursor shows both: "Value 0.437 (measured 1234)".

## [0.30.0] - 2026-10-16

### Added

- **Flatfield correction.** A new **Flatfield** section in the Analysis tab divides every image by a flat — an image of the beam with no sample — so the beam's profile cancels out, as imaging users asked for. **Use current image** keeps the frame on screen (a single image taken before a scan, say) as a TIFF in the data folder's `flatfields/`; **Choose file…** takes a TIFF or CBF. **Scale** is **Counts** (divided by the flat, times its mean; the default) or **Transmission** (0 to 1). Flat pixels that cannot be divided by — masked, zero, overflowing or below 5 % of the mean — and the frame's own gaps have no value; inpainting, when on, fills them after the correction. The image, the histogram and auto contrast, the ROI statistics, PNG/GIF exports and live images follow; the footer shows **Flatfielded**, and a flat of the wrong size is not applied. **Convert Dataset** has a **Flatfield** box: TIFF holds the corrected values as 32-bit floats, CBF only the Counts scale; the header names the flat and the scale. Both the browser's and the server's copies of the division are held to the same test cases.

## [0.29.2] - 2026-10-15

### Added

- **Inpainting can set a fixed value instead of interpolating.** A **Method** choice in the Inpainting section: **Interpolate** (as before, the default) or **Fixed value**, which sets every flagged pixel to one **Value** — the background, say, so the gaps disappear into it. **Background** and **Foreground** copy the contrast's current low or high end into the field once — as a whole count for integer data, four significant figures for float data, rather than an auto-contrast percentile like 7.99992 — so a later contrast change does not alter what is filled or exported. Saturated pixels and the margin apply to both methods. The image, statistics and PNG/GIF exports follow; Convert Dataset sends `inpaint_method` and `inpaint_value` (checked on the server; integer files clip the value to their type), its label adds ", set to N", and the TIFF/CBF header says "set to N by ALBIS".

### Changed

- **FastAPI 0.143.0 and NumPy 2.5.4.** FastAPI now sets up OpenTelemetry exporters only when asked; ALBIS configures no telemetry, so nothing changes. The licence table states the new versions.

## [0.29.1] - 2026-10-15

### Added

- **Inpainting can fill a margin around flagged pixels.** The pixels next to a gap or a defective pixel are often unreliable too. **Margin** (0–5 px, default 0) in the Inpainting section fills that many pixels around every flagged one as well — a square, so the 8 around a dead pixel at 1 px — and the fill starts beyond them. It applies to everything inpainting fills, gaps included, follows into the image, the statistics and the PNG/GIF exports, and into TIFF/CBF from Convert Dataset (`inpaint_margin`, 0–5, on the export and live-frame endpoints), whose header says "and N px around them". The option labels are shorter ("Saturated pixels", "Margin"), explained by the section's (?). **Saturated pixels** is now on by default: most images are inpainted to look whole, and saturated pixels break that as much as gaps; untick it to keep them.

### Changed

- **The Inpainting section is shorter.** Its paragraph of explanation is now behind a **(?)** beside the options. The section shows the switch, how many pixels were filled, and its options on one line.

### Fixed

- **The frame number beside the slider shows in full.** The box had a fixed width with room for about three digits beside its arrows, so frame 2000 read as "200". It is now as wide as the series' largest frame number.

## [0.29.0] - 2026-10-14

### Added

- **Inpainting: gaps and defective pixels filled from their neighbours.** A new **Inpainting** section in the Analysis tab, asked for by imaging users who used ImageJ's Remove Outliers with an 81-pixel median to hide module gaps. ALBIS knows which pixels to fill — the detector's mask marks the gaps and the defective pixels, a PILATUS CBF its -1 and -2 — so nothing is guessed and there is nothing to tune. Each pixel is interpolated straight across its gap along its row and its column from the pixels on either side (each side the median of the five nearest, so a small spot at the edge does not streak across), weighted toward the short way across; where two gaps cross, a further round fills from the first. Gradients and edges carry straight through. **Also fill saturated pixels** is an option, off by default. The image, the ROI statistics and line profile, and the PNG and GIF exports follow; the ROI's gap and defective counts stay, marked "filled". **Convert Dataset** has an **Inpaint** box, ticked while inpainting is on: TIFF and CBF files then hold the filled values instead of -1 and -2, and their header says so; live images are filled with their source's mask. The footer shows **Inpainted** while it is on. The viewer fills a frame in tens of milliseconds and the export about 0.35 s per EIGER2 4M frame; the browser's and the server's copies of the method are held to the same test cases. Removing outliers the mask does not flag is left for later.

## [0.28.0] - 2026-10-13

### Changed

- **The Overlay tab is now the Analysis tab.** It holds the ROI with its statistics, resolution rings and the peak finder — analysis, which the old name, describing only how it is drawn, did not say. The tabs read **View · Data · Analysis · Detector**. The command palette entry is renamed with it ("Panel: Analysis Tab"; typing "overlay" still finds it), and all 13 languages, the user guide and the help page follow.

- **The known detectors belong to the ALBIS server, not the browser.** 0.27.0 kept the list in each browser, so it was lost to a different browser, a cleared cache or a changed port, and could not be moved. It is now one file on the computer ALBIS runs on, `~/.config/albis/known_detectors.json` beside `server.json`, so it survives upgrades, is the same in every browser, and on a shared server is the same for everyone. **`ui.known_detectors_file`** (or `ALBIS_UI_KNOWN_DETECTORS_FILE`) points it elsewhere — for one lab-wide list on a network drive, say. The server applies each change itself, re-reading the file under a lock and writing it atomically, so simultaneous changes add up and a hand-edited file is picked up. Changes show at once; one that cannot be saved is taken back, with a note in the list. Others' changes arrive when the list opens or the window gets the focus. Lists kept in the browser by 0.27.0, and the address history before it, are handed to the server on first start and then removed from the browser. In Docker, mount `/home/albis/.config/albis` to keep the list.

- **Plainer names for the Detector tab's quick buttons, and their settings folded away.** Users found "Snap" and "Continuous" unclear: they are now **Single image** (one image now) and **Live** (images shown live until Stop, nothing saved). The checkbox that was "Live view" — which shows the detector's images in the viewer — is now **Show images in ALBIS**, so it no longer reads like the Live button. That checkbox and the exposure and rate fields now sit behind a **⚙** at the end of the button row, folded by default and remembered when opened, which leaves the tab with the buttons, the status line and the sensor tiles. All 13 languages follow.

## [0.27.0] - 2026-10-13

### Added

- **Known detectors under the address field.** A lab has a few detectors at fixed addresses, and an IP does not say which one it is. Every detector that answers — Connect in the Detector tab, Test or a started SIMPLON monitor in the Data tab — is now remembered with its model and serial number, with no save step, and both address fields offer the same list. It opens on a click into the field, with ▾ or ↓; typing narrows it by name, address, model or serial; picking a row connects (or tests). ☆ keeps a detector at the top (also beside a connected detector's name), ✎ names it ("Lab 2 – P4"), × removes it; the others are the last eight used. The serial follows a detector to a new address instead of listing it twice. The list replaces the browser's address suggestions, which showed bare IPs and could not be edited; addresses remembered by earlier versions are taken over. It stays in the browser, like the other settings.

## [0.26.5] - 2026-10-12

### Fixed

- **The Intel Mac build is finished on Apple silicon.** From 2026-10-12 GitHub's Intel macOS runner could not fetch notarization tickets from Apple — every staple and validate lost its connection, five tries of five, for 0.26.2, 0.26.3 and 0.26.4 — although notarizing worked, the runner image was the same as for the builds that passed, and the Apple-silicon runner fetched fine. The Intel app is now signed and notarized on the Intel runner and stapled, packaged into its DMG and checked on an Apple-silicon one (`ALBIS_MACOS_PHASE` in `scripts/sign_macos.sh`, the `finish_macos` job in the release workflow). The files and their checks are the same as before; the app inside the DMG is still launched, under Rosetta. A dry run produced all 15 release files.

## [0.26.4] - 2026-10-12

Tagged but not published: the macOS x64 build could not fetch its notarization ticket from Apple (see 0.26.5). Its changes ship in 0.26.5.

### Changed

- **An ROI no longer gets in the way of panning, and its centre is easy to see.** A left-drag inside an ROI moved it, so with a large ROI the only way to move the image was to zoom out and find a spot outside it. Inside the ROI a drag now pans the image like anywhere else; the ROI moves by its **centre handle**, which a box now has too (a line still moves by dragging the line, which covers nothing). The centre — for a circle or annulus a thin white cross that vanished on a bright image — is a crosshair with the outline's dark halo and a handle like the others, readable on white and black. The cursor says what a drag does: move over the centre or a line, resize over a corner, a pointer over the radius and end handles.

- **The detector's data page sits with the files.** The "Data page" link in the file writer's header line is now a small ↗ in the **Files on the detector** heading, beside the count (or after "Files on the detector: none · Refresh"), so the two ways to the files are together. Its tooltip says what it opens; clicking it opens the page in a new tab without opening or closing the list.

### Fixed

- **Large ROIs move and resize smoothly.** Every pointer move recalculated the ROI's statistics over every pixel inside it — about 22 ms for a circle around a whole 1M detector, more than a frame — so the outline lagged the pointer. A box felt fine only because boxes are usually smaller. The outline is now redrawn on every frame and the statistics follow at most every three times their own computation time: a small ROI still updates on every frame, a large one about 15 times a second, and the numbers always end on the last position. The statistics themselves are also about 3.5 times faster: they built about five small objects per pixel and collected every value in a growing list, and now run in one allocation-free pass with a counting median for integer data (an annulus of 5.6 million pixels on a 9M frame: 315 ms per update before, 91 ms now). The numbers are unchanged; a test compares both paths over random data with and without masks, in-data flags, saturation masking and float NaN.
- **The macOS release check retries validating the notarization ticket,** as signing now does: one dropped connection to Apple there failed 0.26.3's first macOS x64 build although the ticket was fine.
- **A detector address that does not answer no longer half-switches the Detector tab.** Connecting to a new address took it over before trying it: when it failed, the tab kept the previous detector's name, settings, files and buttons while polling the new address and showing it unreachable, so Acquire or Stop went to an address with nothing behind it. The new address is now tried on its own and taken over only once it answers. Until then the detector already connected stays connected and polled — it may be in the middle of a series, and a typo must not take its Stop button away — the error shows under the address, which keeps what you typed, and **Cancel** beside Connect goes back to it. A first connect that fails leaves the tab in its starting state, with nothing polled in the background.

## [0.26.3] - 2026-10-12

Tagged but not published: the macOS x64 build could not fetch its notarization ticket from Apple (see 0.26.5). Its changes ship in 0.26.5.

### Fixed

- **macOS builds survive a dropped connection while stapling.** Signing staples Apple's notarization ticket to the app and the DMG and validates it, both of which fetch the ticket from Apple; a single dropped connection there ("The network connection was lost", error 68) failed the whole release although the notarization had been accepted. It happened five times running on the macOS x64 runner for 0.26.2. Stapling and validating are now tried together up to five times, 20 seconds apart, before the build fails; a test checks that no stapler call bypasses the retry.

## [0.26.2] - 2026-10-12

Tagged but not published: the macOS x64 build failed to staple its notarization ticket five times. Its changes ship in 0.26.5.

### Added

- **Convert Dataset works for live sources.** With the SIMPLON monitor, a JUNGFRAUJOCH preview or the Remote Stream as the source, **File → Convert Dataset** saves the **Current image** or **All images in the live history** as TIFF or CBF. Before, it sent the source's label as if it were a file and failed with "File not found". The browser sends each frame to a new endpoint, `POST /api/export/data/frame`, which writes it as a converted file would be: the same pixel conventions, the same header with the energy, distance, beam centre, threshold, series and image number the source reported (values a source leaves at 0 are left out rather than stated as 0), and ALBIS's provenance line naming the source. Files go to `live_export` in the data folder by default, named by series and image number where known (`simplon_monitor_s189_00009.cbf`); a note says these are the live preview images, and the complete series is in the detector's files. Convert Dataset stays greyed out, with the reason, until a live source has shown an image; Open Image after the export keeps the detector's monitor on.

### Changed

- **Wording for any lab or facility, not only beamlines.** ALBIS runs wherever a DECTRIS detector does, so the Detector tab now points to "your instrument's control software" rather than "your beamline's control system", and turning the stream off warns about "a data pipeline" rather than "a beamline pipeline" (in all 13 languages). The README, User Guide, help page, Power User Guide, Network and Privacy, Security, Contributing and Governance documents say "instrument control system", "lab or instrument network", "a detector's data folder" and "your organisation's IT group" where they assumed a beamline or a facility. Diamond I23 stays as the worked example of a tilted multi-panel detector.

### Fixed

- **Converted images read back as a series.** Convert Dataset named its files `series_190_master_entry_data_data_f000001_thr01.cbf`, and a second export added `_001` after that: the last number in the name was the threshold or the counter, so ALBIS (and XDS, DIALS or ALBULA) took them for a series of thresholds, not of frames. Files are now named like a detector's own images, the number last: `<name>[_thr<n>]_<number>`, 5 digits, e.g. `series_190_00007.cbf`, or `series_190_thr2_00007.cbf` with several thresholds (one series per threshold, template `series_190_thr2_?????.cbf`). The default name is the source's without `_master`, the standard `/entry/data/data` left out. A frame keeps its own number — its place in the dataset, or the number in a source image's name — also when exported alone. With overwrite off and files of that name present, the whole export takes a new name (`series_190_2_…`) instead of a counter after some of its numbers.

## [0.26.1] - 2026-10-10

### Changed

- **The help page (F1) has the start screen's look.** The wave picture as a header across the page, fading into it at the sides, with the DECTRIS wordmark it carries and, in the dark above the contours, the ALBIS wordmark in Michroma, the tagline and the running version; a contents column that stays beside the text and marks the section you are reading (a row of chips on a narrow window); the app's own Inter at a readable width, keys as keycaps, arrows as → rather than ->, a "More in the User Guide →" link under each section, a short section on the beta Detector tab, and a footer with version, licence, citation and the DECTRIS logo. It loads only fonts shipped with ALBIS, as before nothing from the internet.
- **About opens with a banner** of the wave picture, the ALBIS wordmark in the dark above the contours, instead of a 340 px icon taking half the dialog, and shows the DECTRIS logo in white on the dark card, as the start screen does, instead of navy on a white box.

## [0.26.0] - 2026-10-10

### Changed

- **A tidier Data output in the beta Detector tab.** Each output — file writer, stream, monitor — shows its switch, its main settings and its state; the rest is in closed sections, their open state remembered per browser. The file writer's **Data page ↗** is in its header line, the next file's name sits under the name pattern, and the free storage is only in the section header. **Files on the detector (35)** is a closed section with the list, Refresh and **Delete all files** as a real button. Each output's **More settings** holds all its other settings, moved from Advanced — for the file writer also the detector's compression, which the stream uses too — with labels and a **?** each, and its SIMPLON commands: **Initialize file writer**, **Reset stream**, **Clear buffer** and **Initialize monitor**. Initialize resets the output for every program using it, as its tooltip says; the backend now accepts it for the file writer and the monitor. Each action has one home: Reset stream and Delete all files left Troubleshooting (now **Commands**, see below). The monitor's Watch live images link is gone (Live view under Acquire does it), and so is the second "Nothing will be saved" warning: the one under Acquire stays.

- **Advanced fits on one screen.** Its groups are closed sections titled with their number of settings — "Corrections (8)", "Geometry and metadata (22)" — their open state remembered per browser; typing in the filter opens the ones with matches and clearing it closes them again. The goniometer's start and increment of each axis share a row under "Start" and "Increment": five rows instead of ten mostly empty ones. Units a detector does not report (a PILATUS4 sends none for these) come from the SIMPLON reference: beam centre in px, distance in m, goniometer angles in °; Detector information reads "150 µm", "450 µm", "0.1 µs" and "3.45 ms" instead of 0.00015, 0.00045, 1e-7 and 0.0033445.
- **Every setting in Advanced has a ?,** at the right of its field as in Acquisition, so they line up: what it does, from the SIMPLON reference, for the corrections, counting mode, ROI, trigger delay, test images, beam centre, distance, wavelength, element, goniometer angles and the metadata names; for the few without a sure one-line description, its SIMPLON path and allowed values. The Detector information table stays compact, without. **counting_mode** moved from Readout to Corrections: it decides what a pixel counts, as they do. In all 13 languages.
- **Troubleshooting is now Commands, with every command in one place.** Arm, Trigger, Disarm and Cancel series (under Series) and Re-read settings and Re-initialize (under Detector) moved there from the bottom of Advanced: one row of buttons each, every button with a **?** saying what it does and its SIMPLON command, and a note for how the latest went. Advanced holds settings only. The sections now run Acquisition, Data output, Commands, Advanced, with Activity, the log, at the bottom.
- **Command buttons run at once and say what they are doing.** Initialize file writer, Reset stream, Clear buffer, Initialize monitor, Refresh, Delete all files and every button under Commands show a spinner in place of their label while they run (the button keeps its size, so nothing beside it moves), "Working…" beside them, then "✓ Done" for a few seconds, or "✗" with the detector's reason until the next try. Before, the only trace was a line in the Activity log, which is often closed. Their questions are gone too: they opened at the top of the tab, far from the button, which was confusing. Only **Delete all files**, which cannot be undone, takes a second click on the same button within 4 seconds ("Click again to delete 35 files"). The labels lose their "…", which promised a question.

### Fixed

- **Long durations read as hours.** A 10-hour series read "600:00 min" in the Acquisition header and the progress line; it now reads "10 h" ("1:30 h" with minutes), and the progress "0:00:13 of about 10:00:00 h". The count time's limit reads "1 h", not "60:00 min". Seconds are rounded on the whole, so 179.7 s is "3:00 min", not "2:60 min".
- **Disarm and Cancel series no longer hang while a series runs.** Sent during a running trigger, they are carried out at once and answered with their result, but the panel waited for them to appear in the detector's status, which went on showing the trigger: the button kept spinning until a two-minute timeout. Their answer now counts. A series ended this way says "stopped after …", and a series armed from Commands reports its number ("Series 12 done", not "Series - done").
- **A switch just flipped is no longer "changed by another program".** A status poll asked before an output was switched and answered after it carried the old state: the panel logged the change as made elsewhere and showed the output as it was before, off when it was on. An answer whose request overlapped a write is now set aside; the next poll brings the state after it.
- **A field in Data output no longer loses what you are typing.** The status poll rebuilt Data output every few seconds, wiping a half-typed name pattern; it now rebuilds only when something shown changed, and never while you are in one of its fields.

## [0.25.2] - 2026-10-10

### Changed

- **A leaner Detector tab that holds still.** The section is six compact rows: name, serial and address ("D029661 · 192.168.20.191 ↗ · Change"); the state; the buttons; one line under them; Live view with Snap's and Continuous' timings; the sensor tiles. Beside an idle state there are no words: the **Acquisition** header sums up the series with its estimated size ("20 images · 20 s · ≈ 22 MB", how it is estimated on hover), open or closed, and the **Data output** header the free storage ("161.0 GB free"). The line under the buttons shows one thing at a time: what would make the series fail (in amber, a line per problem, instead of a yellow box), its progress while it runs (on one line, where it used to push the buttons down from above), the result after it, or a question ("Acquire anyway?" takes the place of the warning it repeats; Stop, Initialize, Delete files… and the "changed elsewhere" notice appear there too, and a question asked from further down scrolls into view). It keeps a line's height when empty, so nothing below it moves.
- **The buttons keep their shape.** Snap and Continuous are one block of equal widths beside Acquire, without "· 1 s" and "· 10 Hz" (their tooltips say both); while anything runs — a series, Snap or Continuous — Stop takes exactly that block, and the big button says what runs. Acquire never changes size or position: a quick action used to show a wide Acquire, then Acquiring | Stop, then the three buttons again. Before Initialize, Snap and Continuous show disabled rather than disappear.
- **Live view, Snap and Continuous on one line.** "Show images while acquiring" is now **Live view**, with Snap's exposure and Continuous' rate beside it under the buttons (moved from Advanced → Quick actions), remembered per browser and locked while a quick action runs. Continuous' longest run is no longer a setting: always 10 hours, long enough for any alignment and well inside the detector's one-week limit.
- **Each threshold has its images switch beside it.** The row of image chips under the thresholds is replaced by an on/off switch next to each threshold's energy (what it does is said on hover), and the difference image is a row of its own with the same switch, labelled simply "Difference" (its "?" says it is threshold 1 minus threshold 2; the switch and the activity log keep "Difference image") — the control every other on/off setting uses. The energies stay as they are whatever is switched: they decide what is counted. The switches have a column of their own left of the energies, so every number field in the Acquisition section is the same width and the fields and the switches each line up. A single threshold still has no switch. Every **?** in Acquisition and Data output sits in a column of its own right of its field, so they line up too instead of following the length of each name (File writer, Stream and Monitor keep theirs beside the name: they have no field, and their state is on the right); Advanced is unchanged.

### Fixed

- **Stop during Snap or Continuous stops them, also while they set up.** Pressed before the detector was armed, Stop went unheard and Continuous went on to run; now the quick action takes no series, and what it had changed is put back.
- **A stopped series says so.** Its result line read "Series 108: 20 images · 7.24 s", the count it was set to rather than what it took; after Stop it now reads "Series 108: stopped after 7.24 s", with its files and Open in ALBIS as before, and the activity log no longer calls it done.
- **Snap and Continuous no longer make the Detector tab jump.** Their own temporary settings — the file writer and stream briefly off, the detector idle between steps — flashed the pre-flight warning ("Nothing will be saved") and made the buttons appear and disappear. While a quick action runs, the pre-flight line holds as it was, the buttons stay put and the settings are locked; the check works as before for your own Acquire.
- **A file opened with ALBIS replaces a live source.** Double-clicking a file (or Open With) while the SIMPLON monitor was the data source opened a new window that restored the saved source and kept following the monitor. The file now becomes the source, as with File → Open. The detector's monitor itself is left on: another ALBIS window may still be showing it live.

## [0.25.1] - 2026-10-09

### Changed

- **The ALBIS wordmark is set in Michroma,** a wide, squared face that sits with the DECTRIS wordmark in the splash picture: the title on the start screen, and a new wordmark under the icon in Help → About. Only the wordmark: the interface stays in Inter. Michroma 1.100 (SIL Open Font License, no reserved font name) ships unmodified in `frontend/vendor/` with its licence text, listed in THIRD_PARTY_LICENSES.md; `tests/test_bundled_font.py` checks the file, its licence and that only the two wordmarks use it.
- **A new splash picture.** The start screen shows DECTRIS's wave picture with the DECTRIS wordmark instead of the diffraction rings, fading into the black on every side rather than ending in straight lines (a CSS mask). Shipped as a 137 kB WebP at 1920 px, where the rings were a 943 kB PNG. With the wordmark in the picture, the "developed at DECTRIS" line under the ALBIS title is gone. GOVERNANCE.md lists the picture with the logo as a DECTRIS trademark outside the MIT licence. The text under the title is simpler too: once ALBIS is ready, the "Ready. Open a file to begin." line gives way to the **Open file** button alone, and the hint under it adds only what the button does not say — "or press ⌘O" (Ctrl+O elsewhere), or, with ALBIS on another machine, "or drop files here to upload them". Starting, loading and failures still show their status line.

### Fixed

- **Open in ALBIS switches the data source to File.** After a series watched live, the copied series opened while the data source stayed on the SIMPLON monitor; it now switches to File, as File → Open does. The detector's monitor stays on: the Detector tab manages it, and its next live view needs it.

## [0.25.0] - 2026-10-09

### Added

- **The Detector tab closes the loop from a test series to its data.** After a series, a line sums it up ("Series 15: 1000 images · 10 s · 2 files, 48 MB") with **Open in ALBIS**, which copies the series from the detector into a `detector/<address>/` folder in ALBIS's data directory and opens it like any file — the full data, with every tool, not the live preview (`POST /api/detector/series/fetch`, beta).
- **Snap and Continuous beside Acquire.** Snap takes one 1 s image now, whatever the series is set to; Continuous takes images at 10 Hz, shown live, until Stop or for at most 10 hours — an alignment view that saves nothing (the file writer and stream are off while it runs, and Stop asks no question) and stays inside the one-week limit a detector puts on a series. Both change the series settings only for themselves and put back what was there before the first change, also after Stop or an error, in an order that keeps the detector's enable-mode rule satisfied at every step; their temporary writes stay out of the activity log. Tried on a PILATUS4: its settings were identical afterwards, value by value. The buttons say what they take ("Snap · 1 s", "Continuous · 10 Hz"), and Advanced → Quick actions sets Snap's exposure and Continuous' rate and longest run, remembered per browser.
- **A pre-flight line before a series.** "✓ Ready · about 33.5 MB with bslz4, estimated, 155.2 GB free" — images × pixels × bit depth × delivered images, divided by an estimated compression factor (4 for bslz4, 2 for lz4, none when the file writer does not compress) — or what would make the series fail or useless: not enough storage for it, a name pattern without `$id`, high voltage not ready, a threshold above the photon energy, nothing saved. Acquire then asks once, listing them.
- **The timing reads as a rate:** "100 Hz · 0.1 µs between images" under frame and count time.

### Changed

- **The enable trigger modes work as the detector means them.** They are named "Internal, enable" and "External, enable" (they read "per image"). Choosing one sets images per trigger to 1 first, which the detector requires (it refuses the mode otherwise); while one is set, images per trigger shows a fixed 1. In internal enable, an **Exposure** field sits next to **Trigger** once armed, and each press sends its own exposure, as SIMPLON's trigger command allows; the tab counts "Image 2 of 3", and frame time, which plays no part, moves to Advanced. In external enable, the armed detector waits for its signals, whose length sets each exposure, and the tab says so; frame and count time move to Advanced. The Acquisition header reads "100 images · exposure per trigger" or "· exposure by signal". Tried on an EIGER2: an exposure longer than the frame time is accepted, a trigger without one uses the count time, and the series ends by itself after the last trigger.
- **A refused setting says why.** When the detector refuses a value, the Detector tab shows the detector's own reason ("number_of_images must be 1 for trigger mode inte") instead of only the HTTP status; SIMPLON failure details carry it as `detector_message`.

### Fixed

- **The Detector tab lists the files on a PILATUS4.** Its control unit answers the file list as a parameter, `{"access_mode": "r", "value": [...]}`, not the plain list the SIMPLON reference shows, so the tab said "Files on the detector: none" with 47 files there. Both forms are read now.
- **The Detector tab's progress time no longer jumps.** It switched between no, one and two decimals as the seconds ticked ("6.5 s", "6.56 s"); it now keeps one format for the whole series — one decimal under a minute, two under a second, minutes and seconds above — in fixed-width digits.
- **"Locked while busy" fits its label.** The Acquisition header's note was cut off ("Locked while the detector is bus…"); it is shorter in every language, and the Detector tab's section labels have more room.

## [0.24.2] - 2026-10-09

### Added

- **Quick access to the detector's web interface.** Once connected, the address under the detector's name is a link (↗) to the control unit's own web interface, opened in a new tab. Only an http(s) address becomes a link, as for the Data page link.

### Changed

- **The Detector tab is described as what it is: a quick-test tool, not a control system.** The README mentions it once, at the end of Highlights; the User Guide section is now "Test a detector (beta)" and starts with what it is for (a first image, checking a detector, demos, learning the SIMPLON keys) and what not (experiments under a beamline control system, scans, sequences, unattended or shared use), with a shorter feature list; the help page and the `ui.detector_control` description say the same. In the app, the tab says so under the address until connected, and the Settings checkbox reads "Beta: detector control, for quick tests". The Compatibility Policy now lists beta features — the Detector tab, `/api/detector/*` and `ui.detector_control` — as not covered, so they can change in any release; API Contracts lists the endpoints under that heading.

### Fixed

- **The Detector tab works with an EIGER1 and other SIMPLON 1.6 detectors.** It always spoke SIMPLON 1.8.0, which a 1.6 detector refuses ("Incompatible version"), so connecting failed. ALBIS now reads the detector's own API version when it connects and uses it. On 1.6 it also reads temperature, humidity and high voltage under their 1.6 names (high voltage shown in volts), converts the free storage, which 1.6 reports in KB, and sends one request at a time: an EIGER1's control unit answers them in turn, and twelve at once left a third of the settings, sometimes the detector's name, timed out. Requests that time out or fail on the server are now asked again once, on any detector. The simulated detector takes `--api-version 1.6.0`.

## [0.24.1] - 2026-10-08

### Changed

- **The Detector tab's settings take less than half the room, and say what the detector delivers.** Every setting is one line: its range shows while the field is being edited and in its **?**, and a refusal or an adjustment by the detector still shows in the row. The groups — series, timing, energy — sit side by side as compact columns when the panel is wide enough, so each name stays close to its field. Each threshold is one row with its energy, for detectors with one to four thresholds; an **Images** row of chips (Threshold 1 … 4, Difference 1 − 2) says which images the detector delivers, and warns when none is selected. The threshold energies are no longer shown as unused when their own images are off: they decide what is counted, and the difference image is calculated from them. A single threshold offers no choice, since switching it off would switch off the images; its mode stays in Advanced. Every on/off setting, in Advanced too, is a switch instead of an On/Off dropdown. The Acquisition header sums up the next series ("100 images · 10 s"), and the explanation of Show images while acquiring moved into a **?**. The simulated detector takes `--thresholds 1-4`, to try a PILATUS4-like layout without hardware.
- **The Detector tab's cards are shorter.** Once connected, the address shrinks to a line under the detector's name, with **Change** to bring the field back, instead of a "Connected to …" line repeating the name. The file writer shows the next file, the free storage and the detector's data page on one line; the stream's description is left to its **?**, and the dropped-images count reads "Last series: 26 images not received", explained in its own **?**; **Watch live images** sits in the monitor's header line; an empty file list is one line. In Advanced, free-text settings share the line like the others, dropdowns have room for longer choices, a value outside the detector's list shows as "(none)" rather than a blank, lengths in metres read in µm or mm, and Detector information is a dense table in two columns when there is room. **Delete all files on the detector…** is marked as the step that cannot be undone.

### Fixed

- **Long panel sections were cut off.** An open section was capped at 2000 pixels for its open/close animation, so on a real detector the end of Advanced could not be reached. Sections now take their full height and fade open and closed.
- **Scrolled content showed through the tab bar** (View, Data, Overlay, …), whose background was 72% opaque. It is now opaque with a blur.
- **Help → View Backend Log wobbled while following the log.** Each automatic reload, every three seconds, showed a "Loading…" line above the controls and removed it again, pushing the log down and back; with a log shorter than the window, the whole dialog grew and shrank. Follow now reloads quietly, and the log is only rewritten and scrolled when it changed. Opening, Refresh and a new line count still say they are loading.
- **On Windows, Show in folder after downloading an update opened Explorer behind the browser.** The ALBIS server is not the foreground program, and Windows does not let a background program raise a window. Explorer now opens with the downloaded installer selected (shown, never run) and is brought to the front. Help → Open log, which opened Notepad behind the browser for the same reason, comes to the front too.

### Security

- **The Detector tab's "Data page" link is made only from an http(s) address.** It was built from the typed detector address, which the address cleanup passes through unchanged when it carries another scheme, so `javascript://…` could have become a link that runs script when clicked (CodeQL `js/xss-through-dom`; only someone typing into their own ALBIS could set it up).
- **The SIMPLON API version is checked without a regular expression**: one to four dot-separated runs of ASCII digits, so a long run of digits cannot make the check backtrack (CodeQL `py/polynomial-redos`).

## [0.24.0] - 2026-10-08

### Added

- **Beta: control a DECTRIS detector from ALBIS.** A new **Detector** tab, hidden until Settings → Viewer → Beta: detector control is switched on (`ui.detector_control`, off by default; the `/api/detector/*` endpoints answer 404 while it is off). Enter the detector's address and connect; every field is built from what the detector says about the parameter over SIMPLON (1.8.0 or later) — value, unit, limits, allowed values, access — so each model gets its own form.
  - **State and commands.** The detector state with the one sensible next step (Initialize, Acquire, Stop), temperature, humidity and high voltage, and a progress bar that runs on the clock (every 100 ms) rather than jumping with each status poll. Initialize (up to two minutes) and Trigger (until the series ends) run in the background, one command at a time, with Abort, Cancel and Disarm always getting through.
  - **Settings.** Ordered by how often they change: images per trigger, triggers, trigger mode; frame time, count time; then energy and each threshold with its on/off mode (`threshold_energy` is not repeated as `threshold/1/energy`). Out-of-range values are refused before sending; only values the detector really moved are marked as adjusted (SIMPLON lists what changed "or may have been changed"), and the mark fades back to the range. Values are rounded for display (8047.8 eV, not 8047.7798) and units shortened (Å); free-text fields take the whole row; dropdowns have no "N options" hint and the tab shows no hover bubbles.
  - **Explanations.** A **?** beside each setting explains it in plain words, written from the SIMPLON 1.8 reference, and names its key (`SIMPLON: detector/config/count_time`), for the core settings, the file writer, stream and monitor. Settings without an explanation, all in Advanced, show the key as their name. An open explanation stays open when the live status rebuilds its row.
  - **Data output.** Switches the file writer, stream and monitor, with their status. The file writer shows the next file name (keeping `$id` until a series was armed here, and flagging a pattern without it), free storage, a link to the detector's data page, and the files on the detector for download; a failed listing says so instead of "No files on the detector". The stream's dropped-images count is explained (images no program picked up, counted afresh at each arm) rather than shown as a fault. A warning when nothing would be saved, and a flag when another program changed something.
  - **Show images while acquiring** (under Acquire, on by default, remembered per browser) makes the viewer follow each series: after a successful arm ALBIS switches the monitor on if needed and the data source to that detector's SIMPLON monitor, leaving the Detector tab open. A refused arm leaves the open image alone, and a later series does not restart a live view already following. **Watch live images** now also restarts the SIMPLON monitor source when it was selected but stopped.
  - **Recovery**, each step behind a confirmation that says what it does: **Re-initialize…** under the sensors when high voltage is not ready or a command failed, with a note saying which; **Delete all files on the detector…** offered on its own when SIMPLON flags the storage as critical or less than 1 GB is free; **Reset stream…** when the stream reports an error, which runs SIMPLON's stream `initialize` and switches the stream back on if it was on (the command alone leaves it off). All three also sit in a **Troubleshooting** section below Advanced.
  - **Advanced** holds every other documented setting, grouped (corrections, readout, geometry and metadata, test images, then each data interface) with a filter, plus the raw commands. The **Activity** log records what happened, naming the subsystem of a non-detector command.
  - **Safety.** Only documented SIMPLON keys and a whitelist of commands are used, writes and commands go through the cross-site guard, and downloads stay on the detector's data directory.
  - **Tested** against a simulated detector control unit that follows the SIMPLON 1.8 reference (`tests/fake_simplon.py`, runnable as `test_scripts/fake_simplon_dcu.py`, with monitor images and a pixel mask so live viewing can be tried without hardware), and on a POLLUX Panorama, whose first hardware test shaped many of the details above.

### Changed

- **The electron-microscopy detectors ARINA, SINGLA, QUADRO and ELA are listed as supported**, in the README and the citation (and with it the Zenodo record, which also gains the keyword "electron microscopy"). Nothing in ALBIS changes: it recognises DECTRIS HDF5 by its layout, not by detector name, and ARINA masters were already handled (`tests/test_hdf5_orphaned_master.py`).

- **DECTRIS is named where people look for who stands behind ALBIS.** The splash screen reads "developed at DECTRIS" under the ALBIS title ("by" will follow once ALBIS is a DECTRIS product, as GOVERNANCE.md describes), translated into all 13 languages. The About dialog and the help page end with the copyright line, "© 2026 Sascha Andres Grimm and DECTRIS AG", and the macOS app (Finder → Get Info) and the Windows installer now state it too. `tests/test_about_dialog_claims.py` keeps all four in step with LICENSE. Help → About also shows the DECTRIS logo, linking to dectris.com: the wordmark exactly as dectris.com publishes it, in its one navy on a light plate, since recolouring it for a dark background is DECTRIS marketing's call. It ships with the installers (`ALBIS.spec`), and GOVERNANCE.md notes that it is a DECTRIS trademark outside the MIT licence. No branding in the working view or in exported files.

## [0.23.1] - 2026-10-07

### Changed

- **The Zenodo record links to the installers and the documentation.** Zenodo archived the source with metadata from `CITATION.cff`, linking only the GitHub tag. A new `.zenodo.json` adds links to the GitHub releases (`isSourceOf`) and to the User Guide and Power User Guide (`isDocumentedBy`); every link type is checked against Zenodo's vocabulary. Zenodo reads `.zenodo.json` instead of `CITATION.cff` when both exist, so `tests/test_zenodo_metadata.py` keeps their title, description, authors, keywords and licence identical. Binaries stay on GitHub Releases only: about 700 MB per release, derived from the archived source.

- **ALBIS describes itself the same way everywhere.** About ten places said what ALBIS is, and no two agreed: an "ALBULA-style" viewer for "synchrotron detector data" (README, GitHub, citation), a "canvas-first" one (About dialog, F1 help), a "local-first diffraction image viewer" (Linux menu), a "fast image viewer" (`package.json`). The README highlighted "built for remote use" while other places said local. The README, GitHub description, citation, About dialog in all 13 languages, F1 help, User Guide, `pyproject.toml`, `package.json`, Linux menu entry and AppStream metadata, and the API page now share one tagline, "ALBULA-style viewer for DECTRIS detector data", and one lead paragraph. The acronym reads **AL**BULA-style **B**rowser-based **I**mage viewer for **S**cientific detectors. The README highlights and the citation abstract now name what was missing: geometry-true resolution rings, pixel values at zoom, series combine, linked windows, PNG figure export, honest exports, working where the data is, and what makes ALBIS easy for facility IT to approve. `tests/test_documentation_consistency.py` keeps every place on the same words. The author is named Sascha Andres Grimm throughout, as in the citation: the About dialog, licence, `pyproject.toml`, governance document and Windows installer said Sascha Grimm.
- **The User Guide explains dropping files in a remote session:** dropping a file from your own computer uploads a copy to the server; on the machine running ALBIS, File → Open… reads it in place instead.

### Fixed

- **The SIMPLON monitor shows every new frame of a sparse acquisition.** With the monitor running, the first frame appeared and later ones mostly did not, though a newly opened window showed the latest. A poll decided whether a frame was new by hashing 2048 bytes sampled across it; on a sparse EIGER frame those bytes were the same zeros from frame to frame, so new frames were taken for the one already on screen. A frame is now identified by the series, image number and timestamp the detector sends, plus a hash of every pixel (`frontend/modules/buffer_hash.js`), which takes about 6 ms for an EIGER2 4M frame and 22 ms for a 16M.

- **Settings stored in the browser now survive a restart: Open Recent, the geometry override, the language, the panel layout and the file browser's last folder.** With `server.port` at its default of 0, the launcher picked a new free port on every start, and a browser keeps `localStorage` per origin, port included, so all of these came back empty. The launcher now binds the last start's port again when it is free (recorded in `~/.config/albis/server.json`), and takes a free one only if that port is gone. A remembered port is treated as someone else's until shown otherwise: if anything answers on it, ALBIS leaves it and picks another, and on Windows the bind is exclusive, since `SO_REUSEADDR` there could take over a port another program listens on. Checked with three restarts in a row (same port each time, no wait for the old connections to clear) and with the port held by another program (a different port, the other program undisturbed). `tests/test_launcher_port_reuse.py`.

- **The spot finder no longer drops sharp, strong reflections as zingers.** To reject lone hot pixels, a candidate needed two of its eight neighbours at 30 % of its own value. A sharp, intense spot fails that: on an EIGER frame from a diamond-anvil-cell series, the strongest reflection (104002 counts, neighbours 15000-31500, thousands of counts around it) had one neighbour at 30 % and was discarded. A neighbour now also counts when it stands 3σ above the local background; a zinger's neighbours are background, so it is still rejected. Over 18 frames of that series, real spots missed (SNR ≥ 5 in a 5 × 5 box and present on a neighbouring frame) went from 43 of 417 to 11, and the share of reported peaks that reappear on a neighbouring frame stayed the same (63 % → 64 %). The background lookup only runs when two neighbours hold at least 3 counts, so single-photon pixels skip it; on a 10-megapixel frame the finder takes about 200 ms, as before.

- **Save As → Viewer Window put the image off its pixel values when scrolled.** The capture (html2canvas) re-creates the scrolled image area in its own copy of the page, and did so imperfectly: zoomed in and scrolled, the image came out shifted against the pixel values and other overlays, or was missing, while the overlays themselves were right. The capture now draws the visible image itself, with the transform the overlays use, in place of the scrolled one. Checked against the live viewer, zoomed to 34.5× and scrolled to mid-image, no pixel of the viewer area differs; zoomed out to 0.8× with 1:2 pixels, 0.12 % differ, along pixel edges. This replaces 0.23.0's smoothing workaround, which the composite makes unnecessary.

## [0.23.0] - 2026-10-06

### Added

- **File → Export Image… (⇧⌘E) writes a PNG made for slides and papers.** The quick exports under Save As write one image pixel per detector pixel. That is exact, but a Pollux frame is 1544 × 96 pixels, and the program showing it on a slide or in a PDF enlarges and smooths it, so it looked blurry. The dialog enlarges by 1×, 2×, 4× or 8× without smoothing, so every detector pixel stays a sharp square. The default is the smallest size at least 2000 pixels wide. Sizes a browser cannot create are listed but greyed out, past 16384 px per side or 100 megapixels. Non-square pixels are drawn at their true proportions. A print resolution (300 dpi by default) is written into the PNG's `pHYs` chunk, and the dialog shows the printed size, so a journal's layout program sizes the figure correctly. **Include overlays** draws the resolution rings, found peaks and the ROI as the viewer shows them, anti-aliased, since a PNG has no palette limit. The entry sits at the top of the File menu and in the command palette. Checked on an exported file: a 2× export consists of uniform 2 × 2 blocks, matches the 1× export pixel for pixel, and states 300 dpi.
- **Pixel values and "As on screen" in Export Image and Export Animation.** A new **As on screen** size exports at the viewer's zoom, so a zoomed-in visible area comes out as it looks. A separate **Pixel values** checkbox draws each pixel's value into the PNG, or into every GIF frame from that frame's own data. It is available when the viewer shows pixel values and each exported pixel is at least the viewer's minimum label cell (18 px by default, Settings → Viewer) on both axes; otherwise it is greyed out and says why. Before, zoomed-in pixel values could not be exported at all, and the overlays checkbox did not cover them. The viewer and both exports now draw labels with one painter (`overlay_painters.paintPixelLabels`). In a GIF the labels get a heavier outline and are quantised to white and black by brightness, since a grey anti-aliased edge would otherwise land on the ring blue.
- **Export Animation enlarges: 2× and 4×,** without smoothing, as Export Image does. Each scale lists its output size, and sizes a browser cannot create are greyed out.


### Changed

- **Save As → Visible Area writes what you see.** It wrote one image pixel per detector pixel, so a view zoomed to 20× saved as a stamp of a few dozen pixels that every program then enlarged and blurred. It now saves at the viewer's zoom and pixel proportions, each detector pixel a sharp block: 1520 × 1020 px instead of 76 × 51 for a 20× view. Zoomed out below 1×, it keeps one pixel per detector pixel rather than dropping pixels. Full Image is unchanged: the exact data, one pixel per detector pixel.
- **Export Animation's sizes match Export Image's.** The field is called Size, has a "?" explanation, and lists 0.1× to 4× and As on screen, each with its pixel size. The default is the largest size up to 1600 px on its longer side, instead of a fixed 50%: a 1544 × 96 Pollux frame stays 1544 px wide rather than becoming a 772 × 48 strip, a PILATUS 300K is 2× (974 × 1238), and an EIGER2 16M 0.25×.
- **Export dialogs say why an option is unavailable.** A greyed-out Include overlays or Pixel values box now has the reason written underneath, for example "zoom in to 25× or more, then choose As on screen", instead of only in a hover nobody tries. The two boxes share one row.
- **No hover hint that only repeats a label.** A button or checkbox without a hint of its own showed its own text as one, so hovering Export PNG covered the button with "Export PNG". Those are gone; hints that say more are unchanged.

### Fixed

- **File → Save As → Viewer Window blurred the image when zoomed in.** The capture (html2canvas) draws the viewer's image canvas, one pixel per detector pixel, through its zoom transform with smoothing on, ignoring the `image-rendering: pixelated` that keeps it sharp on screen. At 20× each pixel became a blurred blob. During the capture, canvases with that property are now drawn without smoothing (`withPixelatedCanvasesSharp`), and each detector pixel is a sharp block as on screen.
- **Export Animation drew non-square pixels square.** The GIF's height ignored the pixel aspect, so a detector with pixels twice as tall as wide came out squashed to half height. The GIF now has the same proportions as the viewer and the PNG export. Checked on exported files with 172 × 344 µm pixels: every detector row is exactly two rows in both the GIF and the PNG.

## [0.22.1] - 2026-10-05

### Added

- **A "?" next to options that need more than a label.** Series Operations' Mode, Operation and Normalization, the mask options and the geometry file each carry one. Hovering or focusing it shows what each choice does, for example what the normalizations divide by and that Median ignores cosmic-ray hits. A click or tap keeps it open, and Escape closes it. It works whether or not hover hints are switched on in the settings, takes no room until asked, and is translated into all 13 languages. `frontend/modules/info_tips.js`; the existing hover hints skip these buttons.
- **The Power User Guide documents geometry files.** It covers when one is needed (a detector that is not flat), where ALBIS looks for one, how to make one with `dials.import`, which fields are read and which are ignored, where the distance and beam centre come from, and a minimal example. `tests/test_dials_expt_geometry.py` loads that example and checks the beam lands where the text says.

- **`scripts/bump_version.py` sets a release's version and date everywhere they are stated.** That is `VERSION`, `package.json`, both places in `package-lock.json`, `pyproject.toml` and `CITATION.cff`, plus the dated `CHANGELOG.md` section and its compare link. `tests/test_version_consistency.py` caught a version left behind, but nothing caught the rest: the lockfile had gone two releases stale, and the citation date and changelog links had to be remembered. Each edit must match exactly once, so a file whose layout has changed stops the bump and is named, rather than being skipped. It refuses an empty `Unreleased` section and a version that is not newer. `--dry-run` shows the diff. `tests/test_bump_version.py` runs it on copies of the real files, so a layout change fails there first.
- **A `/release` skill for Claude Code** (`.claude/skills/release/`) runs `docs/RELEASE_CHECKLIST.md` end to end: pre-flight checks (in sync with origin, CI green, no open Dependabot alerts, licence table current), the bump, release notes in the established style, the commit and annotated tag, and following the release build to a published release. It includes what to do when Apple's notary service answers 403 because a new developer agreement needs accepting. It never starts on its own. `.gitignore` now shares `.claude/skills/` with the repo and keeps the rest of `.claude/` private.

### Fixed

- **Auto contrast no longer shows a cosmics frame as FG 0 / BG 0.** Auto contrast spans the 0.1st to 99.9th percentile of the pixels. On a frame that is almost all background with a few hits (cosmics, a dark run), both percentiles landed on the background. The foreground came out about 0.002 counts above it, shown as 0, and every hit was drawn saturated: yellow on white. With hits on slightly more than 0.1 % of the pixels, the foreground landed on the weakest hits instead, which was no better. When the signal (the pixels above the background) is under 1 % of the frame, the foreground is now its 90th percentile. At 1 % that is the same point the whole-frame percentile picks, so frames with more signal are unchanged. Integer data also keeps foreground and background at least one count apart. On a 1544 × 96 cosmics frame with 163 hits up to 2994 counts, the levels went from 0 / 278 to 0 / 2755.
- **A DIALS geometry file now works for any detector, not only I23.** ALBIS's rings put the sample at the origin with the X-rays travelling along +z, and read each panel's frame as it stood in the file. DIALS writes the beam direction pointing back to the source, so its X-rays travel along −z, and it states panels relative to their group in a hierarchy. An `imported.expt` straight from `dials.import` for a flat PILATUS therefore put the panel behind the sample. The beam centre was not found, and d came out as 0.84 Å where dxtbx gives 1.92 Å. The I23 file had only worked because its panels are local frames that happen to point the other way. The loader now composes the hierarchy the way dxtbx does and turns the lab so the X-rays travel along +z. Checked against dxtbx's own d-spacings, computed with conda-forge dxtbx: a flat PILATUS now agrees within 0.16 %. A hand-loaded I23 file agrees exactly (it was 3.9 % off), and the I23 file found beside the data is unchanged. A file without a `beam` entry is read as before. `tests/test_dials_expt_geometry.py` and `frontend/tests/dials_flat_rings.test.js` hold this, against a real `imported.expt` kept as a fixture.

## [0.22.0] - 2026-10-03

### Changed

- **Detector distance, pixel size, photon energy, beam centre and the geometry file moved to Data → Detector Geometry, with an explicit manual override.** They describe the experiment, not the rings. Besides the rings, they feed the cursor's d readout, the peak table's d column and the geometry a series sum records. ALBIS reads them from the image metadata: file header, HDF5 master file or live stream. The section shows them read-only, with a badge saying whether they came from the metadata, are incomplete, or are manual. **Override manually** makes them editable. A changed field is outlined, and its hint shows what the metadata says. **Reset to metadata** discards the manual values and the geometry file. Pixel size now has separate X and Y fields, each with its axis shown inside the field, as the beam centre's are. A value the metadata lacks shows as "—". Values apply as they are typed; a pixel size that changes the aspect lays the image out again at once. One typed X value applies to both axes unless the data really has non-square pixels. The help overlay names the axis for each of the X and Y fields of pixel size and beam centre, which share one label.

  Manual values now replace the metadata for every image, across files and sessions, until the override is switched off. That is for metadata that is missing, or wrong in a way the user cannot fix at the detector. Fields left alone keep following the metadata, so the energy still changes frame by frame. The override is kept in the browser's `localStorage`, and other ALBIS windows follow a change to it. A cloned window no longer copies the values; it reads them from the file and shares the override. Because the override outlasts the image it was set for, Resolution Rings and Peak Finder show the values in effect in one line, marked *manual* while it is on, with an **Edit** link to the section. Dragging the beam centre on the image counts as a manual edit.

  This replaces three behaviours a typed value used to have, depending on the source. With a geometry file, each field was remembered as manual separately. During a live stream, the whole block locked, with **Reset to live**. On plain files, the next frame's header overwrote the typed value without notice. One rule now applies to all of them. The model is in `frontend/modules/geometry_params.js` and the section in `frontend/modules/geometry_params_controller.js`, which is the only writer of the values in effect. The ring overlay no longer reads form fields.

  What the metadata states is also taken per file now. A file that lacks a value shows it as missing, where before the previous file's value lingered. A geometry file the user chose still supplies its own distance and beam centre, as before. A geometry ALBIS finds by itself, such as the built-in I23 one or an `imported.expt` beside the data, fills in only what the metadata lacks. An HDF5 file without a beam centre no longer centres the rings on the image midpoint, which looked calibrated and was not. Live frames that lack a field keep the last value from the same stream.

## [0.21.1] - 2026-09-30

### Fixed

- **The packaged Linux ALBIS opens the browser again on current systems.** On Rocky Linux 9 the launcher printed "opening browser" and nothing opened. PyInstaller's bootloader points `LD_LIBRARY_PATH` at the bundle's `_internal/` directory, and every program ALBIS starts inherits it: the browser `xdg-open` launches, the file manager, the zenity and kdialog pickers. They then loaded the bundle's copies of system libraries. Since 0.21.0 builds on AlmaLinux 8, the bundled `libstdc++` stops at `GLIBCXX_3.4.25`, and Rocky 9's Firefox died on ``version `GLIBCXX_3.4.26' not found``. A browser that links the system `libstdc++` was likely hit the same way on other current distributions.

  - The launcher now restores the host's `LD_LIBRARY_PATH` at startup (`backend/host_env.py`), using the value PyInstaller keeps in `LD_LIBRARY_PATH_ORIG`, as PyInstaller documents. That covers every program ALBIS starts. ALBIS itself is unaffected, since the dynamic loader reads the variable only when a process starts.
  - The bundle no longer ships `libstdc++.so.6` or `libgcc_s.so.1`. Everything bundled already ran against the build image's `GLIBCXX_3.4.25` copy, and RHEL 8 ships the same. `scripts/check_glibc_floor.sh` now also fails the build if a bundled library asks for more than `GLIBCXX_3.4.25`; the bundle needs at most 3.4.21.
  - When no browser can be started at all, for example with no `DISPLAY` or `WAYLAND_DISPLAY` over SSH, the launcher says so and prints the URL. Before, it went quiet. The "opening browser" line now shows the URL too.
  - `smoke_linux` now also runs on Rocky Linux 9. On every distribution it launches ALBIS with a display and a stand-in `xdg-open`, and fails if the browser is not started, would inherit the bundle's library path, or the bundle carries its own `libstdc++`. It fails on the published 0.21.0 tarball. On Rocky 9, a real Firefox started this way now loads, where it crashed before.

## [0.21.0] - 2026-09-30

### Added

- **The I23 PILATUS 12M's resolution rings work without a geometry file.** The detector at Diamond beamline I23 (S/N 120-0100) has 24 module rows on a half cylinder around the sample. Its header describes a flat detector, so ALBIS drew its rings only once a DIALS `imported.expt` had been loaded by hand or sat next to the data. ALBIS now recognises the detector by its serial number in CBF files and DECTRIS TIFFs, and uses the detector's fixed geometry. That geometry is built from the same blueprint constants as dxtbx's `FormatCBFMiniPilatusDLS12M`, and `tests/test_detector_profiles.py` checks it against an `imported.expt` that `dials.import` wrote for real I23 data. The rings panel reads *Auto geometry: DLS I23 PILATUS 12M 120-0100*. A geometry file next to the data, or one loaded by hand, still takes precedence. Other detectors, including any other PILATUS 12M, are unaffected.

### Changed

- **The Linux AppImage and tarball run on RHEL 8 and 9.** They needed glibc 2.35, which shut out RHEL, Rocky and AlmaLinux 8 (glibc 2.28) and 9 (2.34), the systems many beamline workstations run. Nothing in ALBIS needed 2.35. Every pinned wheel runs on 2.28, and ALBIS on Linux opens the system browser rather than bundling a GUI toolkit. The requirement came from the build machine alone, because a bundle needs a glibc at least as new as the one it was built on, and the build ran on Ubuntu 22.04.

  The Linux build now runs inside the `manylinux_2_28` image (AlmaLinux 8), and `scripts/check_glibc_floor.sh` fails it if anything in the bundle asks for more than 2.28. It uses a pinned python-build-standalone interpreter (`scripts/install_python_standalone.sh`), because PyInstaller needs a shared `libpython`, the image's own interpreters have none, and `actions/setup-python` does not run there. A new `smoke_linux` job starts the finished tarball on Rocky Linux 8, Ubuntu 22.04 and Ubuntu 24.04, each a bare container with only the Python the harness needs, and the release waits for it. Newer systems run a binary built on older glibc unchanged, so Ubuntu 22.04 and later lose nothing.

  The AppImage still needs FUSE 2 on the host. On a managed workstation without it, the tarball needs nothing installed and can be unpacked once to shared software storage for every user.

### Fixed

- **I23 rings no longer collapse onto the beam centre.** The I23 header's `Detector_distance` (0.010 m) is not the sample-to-detector distance. dxtbx reads it as how far the detector is displaced along the beam from its fixed position, 250.13 mm away. ALBIS took the 10 mm as the distance, so even with the geometry file next to the data, the rings came out as though the detector were 10 mm from the sample. For this detector, `/api/image` and the parameters an HDF5 sum inherits from its source image now report 250.13 mm plus the offset: 260.13 mm on the frame the tests use. The header, and the header an export writes, keep the detector's own value, since that is what DIALS reads. Checked against dxtbx, `frontend/tests/dls_i23_p12m_rings.test.js` finds the d-spacing at nine pixels across the detector within 0.18%. With the raw 10 mm it was off by up to 85%, and the pose a hand-loaded `.expt` seeded, which ignores the offset, by up to 3.9%. The remaining 0.18% is half a pixel of beam centre: ALBIS reads `Beam_xy` as pixel-centre coordinates for every PILATUS header, and dxtbx as pixel-corner ones.

## [0.20.2] - 2026-09-29

### Added

- **The Windows installer carries ALBIS artwork instead of Inno Setup's stock images.** The wizard showed Inno Setup's generic blue banner and box icon in the classic style; the only ALBIS branding was the icon of `Setup.exe` itself. A background image now runs behind every page, the button row included, carrying the macOS DMG window's light gradient and faceted ridge, so the two installers look like the same product. The Welcome and Finished pages show the ALBIS icon over the ridge. The other pages show it in the top-right corner, and so does the progress window the in-app **Install Update** shows when it runs the installer with `/SILENT`.

  The first version was tried on Windows and two things were changed. The corner icon was drawn edge to edge, and Inno Setup's area for it is flush with the window frame, so it sat against the frame; it now has a margin inside the image. The inner pages also had nothing but that icon, which is what the background fixes. Getting there needed one more change: with the background under the button row, a banner with its own panel and ridge ends at the top of that row and cuts its ridge off in a hard line. So the banner is now just the icon on transparency, and the background carries the ridge, tall on the left under the icon, where the banner had it, and low under the page text. That was checked with previews built from the Windows screenshots before the next build.

  Each image ships at every DPI step Inno Setup documents, and Setup picks the closest, so the art is not stretched on high-DPI screens. The sizes are the ones the Inno Setup documentation lists: 596x432 for the background, 202x386 for the banner and 58x58 for the corner at 100%. The last two were introduced in 6.6.0, replacing the older 164x314 and 55x55. `tests/test_installer_images.py` checks every file against them, since an image size the tool doesn't expect is what went wrong with the DMG background. It also checks the corner icon's margin and the banner's transparency pixel by pixel. Nothing automated has looked at the result. Inno Setup runs only on Windows and CI installs silently, so the release checklist now includes running the installer interactively.

  Inno Setup is now pinned to 6.7.1 in both workflows. `choco install innosetup` was unpinned, and because the runner image already carries a copy, whichever version the image had was the one that built the installer. `scripts/package_windows_innosetup.ps1` also checks the compiler it actually finds, since `choco` reports a preinstalled copy as "already installed" and moves on. In CI it requires exactly the pin. A local build accepts any version from 6.7.0, the first with background images, and warns if it isn't the pinned one. The first version of this check read `ISCC.exe`'s file metadata. On the runner that is a Chocolatey shim reporting 0.0.0, so the check now reads the version the compiler prints when it builds.

- **The macOS DMG has a designed installer window, not Finder's defaults.** Every earlier release opened as a bare Finder window: default icon spacing, no hint that the app belongs in `/Applications`, nothing distinguishing it from unzipping a folder. It now opens to a fixed-size window on a light background, with a faceted-mountain ridge along the bottom and a large faceted arrow between `ALBIS.app` and an `Applications` alias, both in the app icon's navy and blue. The toolbar and sidebar are hidden, and the app's extension is hidden unless Finder is set to show all extensions.

  The background is light because Finder draws icon labels in dark text on any custom background, Dark Mode included. A dark design in the icon's own navy was tried first and left both labels close to unreadable. It ships as a 1x and a 2x image, combined at build time into one multi-resolution TIFF (`tiffutil -cathidpicheck`). Finder draws a background at one image pixel per window point and never scales it, so a single 2x image shows only its top-left quarter; the first version did exactly that, and passed every automated check while doing it, since those check window geometry and not how the background renders. `docs/RELEASE_CHECKLIST.md` now has a human look at a built preview before a change to the art is committed.

  Built with a vendored, pinned copy of [create-dmg](https://github.com/create-dmg/create-dmg) (`scripts/vendor/create-dmg/`, MIT-licensed, never shipped in the app or the DMG's own contents — the same category as PyInstaller and the AppImage tool, neither of which appears in `THIRD_PARTY_LICENSES.md` for that reason) rather than hand-rolled Finder AppleScript, because getting that scripting reliably right across macOS versions is exactly the hard-won part such a tool exists for. The window/icon geometry lives in one place, `scripts/dmg_layout.py`, which the packaging scripts and the background-art generator both read, so the two cannot silently drift apart — `tests/test_dmg_styling.py` pins that the 1x image is exactly the window size and the 2x exactly twice that, without needing Pillow (not a project dependency; the art tool that uses it, `scripts/generate_dmg_background.py`, is a dev-only script that regenerates the committed pair, the same way `albis_assets/icon.icns` is committed rather than rebuilt at package time) or a macOS runner.

  `scripts/sign_macos.sh` (the release path) and `scripts/build_mac.sh` (the unsigned local/dev path) both call the same `scripts/build_styled_dmg.sh`, replacing two independently-maintained `hdiutil create -srcfolder` staging blocks that could drift from each other — a local dev build now looks the same as a signed release. The one behavior worth naming: Finder's own scripting can time out cold on its very first invocation in a session and succeed cleanly on retry, observed directly while building this rather than theorized. The wrapper retries automatically and, if styling still does not apply, emits a loud `::warning::` rather than shipping a silently-plain DMG — that DMG is still a fully valid installer either way, so this never fails a release over cosmetics, but a quietly-degraded release is exactly the failure mode `0.20.0`'s unstapled DMG already cost a Force Quit to discover once.

### Fixed

- **The live-writer test that failed once on Windows CI now waits for the writer to exit.** `test_writer_presence_drops_when_the_run_ends` signalled the writer to stop and then polled `/api/metadata` every 100 ms while the writer closed the file. The CI log showed the writer's own `close()` failing with `errno 13 Permission denied` as it rewrote the superblock. Every ALBIS read takes an HDF5 file lock. On Windows that lock is mandatory, so a read landing during the close blocks the writer's write, and the writer died with the file still flagged as open for write. The test now stops the writer, waits for it to exit, requires a clean exit, and only then reads. The same interaction can happen outside the test: an HDF5 writer on Windows, or one writing to an SMB share, can have its final close refused while ALBIS is reading the file. Linux and macOS locks are advisory and never block a writer.

## [0.20.1] - 2026-09-24

### Fixed

- **The macOS DMG ships an app with its notarization ticket stapled.** It did not in 0.20.0. `scripts/sign_macos.sh` signed the app, built the DMG from it, notarized the DMG and *then* stapled the app — but a DMG is a sealed copy, so the ticket never reached the app inside it. Anyone installing from the DMG got a bundle that had to ask Apple for a ticket on every launch instead of validating offline: fine on a fast connection, an apparent hang needing Force Quit on a slow or filtered one. The ZIP was unaffected, because it happens to be built after stapling.

  The app is now notarized in its own right, stapled, and only then sealed into the DMG, which is notarized and stapled in turn. `scripts/verify_macos_distribution.sh` now mounts the DMG and runs the full signature, hardened-runtime and stapler checks against the app it actually ships — it previously checked `dist/ALBIS.app` and the DMG container, which is why every check passed while the shipped app had no ticket. `tests/test_macos_distribution_scripts.py` pins the ordering, and fails against the 0.20.0 scripts.

### Added

- **The two update settings are in the interface, not only in the config file.** `ui.allow_update_download` and `ui.allow_update_apply` shipped in 0.20.0 as configuration keys alone, which left them discoverable only by someone reading the Power User Guide — while `auto_check_updates`, the key they sit beside, has had a checkbox all along. Both now appear in **Settings → Connection** under it, and like every other field there they are disabled and marked when the environment is deciding the value, so a managed deployment can still pin them with `ALBIS_UI_ALLOW_UPDATE_APPLY=false`. Installing stays off by default, and a configuration written before the keys existed reads as off rather than inheriting its neighbour's default.

## [0.20.0] - 2026-09-22

### Added

- **The update notification says what to do about the update, not only that there is one.** ALBIS told you a newer release existed and handed you the release page, which lists an AppImage, an AppImage installer bundle, a Linux tarball, a Windows installer, a Windows portable zip, two macOS disk images and a signed checksum list — nine files, none of them labelled as yours. Picking the right one was left to the user, and getting it wrong is easy: the two `.dmg` files differ only by processor, and a portable-zip user who runs the installer ends up with two ALBIS installations rather than a newer one.

  The check now works out how this copy was installed and offers the one thing that applies to it. A packaged build gets the matching asset by name, with a **Download Update** button and the release page still one click away. A container gets `docker pull` with the new tag and a copy button, because a container cannot replace its own image from inside. A source checkout gets `git pull` and the dependency reinstall. Each comes with one line saying how to apply it.

  Detection is local and costs no extra request: an environment variable in the container image, whether this is a packaged build, the platform, the CPU architecture, and on Windows the installer's own uninstall entry — which is what tells an installed copy apart from a portable one. An architecture ALBIS does not recognise deliberately matches no asset and falls back to the release page, because a download for the wrong processor is worse than no download. The asset URL is required to be a GitHub release download, checked in the backend and again in the interface before anything is opened.

  The check itself still makes the one request it always made, switchable off with `ui.auto_check_updates`, and still sends nothing but the running version. What happens after it is the entry below.

- **The update dialog can fetch the release file and check it.** Naming the right asset still left the user to download it in a browser, and nobody verifies a browser download: a truncated 180 MB disk image looks exactly like a complete one until it fails to mount, and the `SHA256SUMS.txt` published beside every release is a file almost nobody opens.

  **Download Update** now streams the asset, hashes it as it arrives, and compares it against the checksum the release published for that filename. A file that does not match is deleted and the dialog says so — that is the case the feature exists for. A release that publishes no checksum list, or does not cover this file, is reported as unverified rather than withheld, because a file ALBIS cannot vouch for is no worse than the browser download it replaces. On success the dialog shows the SHA-256, where the file landed, and a **Show in Folder** button.

  Where `gpg` and the release public key are both available — in practice Linux, where nothing else vouches for an AppImage — the GPG signature over the checksum list is verified too, in a throwaway keyring holding nothing but the bundled key, so a signature trusted by the user's own keyring is not trusted by ALBIS. The public half of the release key ships as `SIGNING_KEY.asc`, fingerprint `F96C C112 D6B4 9230 3C8D  1324 F282 F53D 4BBB 5E98`, so the same two checks can be done by hand — the README says how. Being unable to check is reported and nothing more: a build that ships no key says `unavailable` rather than pretending, and on macOS and Windows the operating system checks notarization and Authenticode itself at install time. A signature that is present and does *not* verify is the opposite, and fails the download outright — a digest taken from a list ALBIS cannot trust is not evidence of anything, and handing over a possibly substituted installer labelled "checksum verified" would be worse than handing over nothing.

  ALBIS still installs nothing. The last step is opening the folder the file landed in — never the file, because opening a `.exe` is running it. Nothing is fetched without a click, only `https://github.com/` URLs are ever requested, a redirect that is not HTTPS is refused, the asset name is validated as a bare filename rather than sanitised into one, and the transfer is capped in both size and time. `ui.allow_update_download` (default `true`) turns the whole step off, leaving the previous behaviour: the button opens the link in the browser.

  Closing the dialog stops the progress polling, not the transfer; reopening it resumes onto the progress bar. A finished download is remembered until a newer release makes it the wrong file.

- **A verified download can be installed from the dialog, where that is safe, and only if asked.** Showing someone the folder their installer landed in is the last step ALBIS could take without making a decision on their behalf. Taking the next one is worth it on exactly two platforms, and not worth it on the rest.

  On **Linux** the whole application is one file, at the path the AppImage runtime reports in `APPIMAGE`, under the user's own home. **Install Update** stages a copy of the verified download beside it and renames it into place, which is atomic: either the old AppImage or the new one is there, never half of either. The file's mode is carried over from the file being replaced rather than assumed, because an AppImage that is not executable is not an application. On **Windows** the installer already knows how to do this — `scripts/installer_windows.iss` signals `ALBISShutdownEvent`, which the launcher listens for, waits fifteen seconds and falls back to `taskkill` — so applying is running it silently and letting it drive, rather than reimplementing any of that.

  Nowhere else. macOS is excluded because replacing a running `.app` bundle needs a detached helper and risks invalidating the notarization the user is relying on; a container cannot replace its own image; a source checkout is the user's working tree. All three keep the download-and-show-the-folder behaviour, whatever the setting says.

  `ui.allow_update_apply` defaults to **false**. A viewer that replaces itself is not something a beamline workstation should do unasked, and the default is the answer for every installation that never thinks about it. Three refusals are built in on top of that: a download whose checksum did not verify is never installed, although it is still offered as a file — handing someone something to run is not the same act as running it for them; nothing is installed while a live watch, series sum or export is running, which the interface reports and the backend checks again for its own jobs; and a failed swap leaves the old version in place, removes the staged copy, and does not close ALBIS, because closing for an update that did not happen is the worst of both outcomes.

  ALBIS does not restart itself. It closes — cleanly, through a shutdown hook the launcher registers, so the JUNGFRAUJOCH bridge and the log handlers still get to shut down — and the dialog says to start it again. A source run registers no hook and is therefore never offered the step, which is correct: it has no launcher to stop the process.

### Changed

- **Every CSV export is one table with a leading comment block.** The ROI export stacked its plots as sections — a `# Title`, a header pair, the rows, a blank line, then the next plot — and the file as a whole was therefore not a table. Numbers imports the lot as a single sheet with the histogram's header sitting in the data and its intensities in the same column as the profile's indices; `pandas.read_csv` needs `skiprows` and `nrows` worked out per section before it can start.

  Each plot now gets its own pair of columns, side by side. Two columns per plot rather than one shared index, because the plots do not share an x axis: a line profile is indexed along the ROI, the projections by pixel column and row, a histogram by intensity in bins that are frequently fractional. A shorter series ends early, which every CSV reader already handles, and a plot that is not on screen contributes no columns rather than an empty pair. Headers are qualified by the plot name, since the axis labels collide on their own — both projections call their y axis *Mean*, and a line profile measures *Intensity* along the axis a histogram counts it on.

  The peak list was already a single table and keeps its fixed English column names, which scripts index by. `pandas.read_csv(path, comment="#")` now reads any ALBIS CSV directly.

  Scalar ROI statistics are still not written, deliberately: min, max, mean, median and the rest are all recoverable from the exported columns, and they are key/value pairs rather than columns, so a table is the wrong place for them.

- **Exports say who produced them.** Every CSV now leads with `# Produced by ALBIS <version> (<commit>)` and a `# Source:` line naming the file, dataset, frame and threshold, plus the ROI geometry or peak count where that applies — the same facts, in nearly the same words, that the CBF and TIFF headers already carried, which is what `COMPATIBILITY.md` promises of every written file. The HDF5 dataset preview's `# truncated` marker moved from after the last row into that block, where a reader skipping the comment prefix can still be told it is holding a preview rather than the dataset.

### Fixed

- **A release candidate is no longer published as the latest stable release.** The release workflow called `gh release create` without `--prerelease`, and GitHub does not infer prerelease status from a semver tag — so tagging `v1.0.0-rc1` would have made it the repository's *latest* release. The update check asks GitHub for `/releases/latest`, which means every installed copy of ALBIS would have been prompted to "update" to a release candidate. Tags carrying `-rc`, `-alpha`, `-beta` or `-pre` now publish as pre-releases, and stable tags say `--latest` explicitly so a stable release published after a candidate takes the pointer back. The flag is applied on the `gh release edit` path too, which is the one a re-run of the publish job takes.

### Security

- The handoff API resolves its manifest path under the same rules as every other endpoint. `POST /api/handoff/v1/jobs` resolved whatever absolute path it was handed and read it, which made it the one file-reading endpoint that ignored `data.allow_abs_paths`. The Docker image sets that key to `false` on purpose — it listens on `0.0.0.0` with no authentication, so without it anything that can reach the port can read the whole container filesystem — and this route went around it. What leaked through was narrow: the response returns only the `path`, `dataset` and `run_id` lifted out of a JSON object, so an arbitrary file is not readable in full, but any path could be tested for existence and a JSON file of the right shape could be read in part. Reported by CodeQL as `py/path-injection`.

  The manifest now goes through `PathPolicy`: an absolute path needs `data.allow_abs_paths`, and a relative one resolves under `data.root` instead of the process working directory, which for a packaged build is wherever the launcher started. Desktop behaviour is unchanged, because the desktop default is `true`.

- A logged HDF5 group path can no longer forge a log entry. The tree route logs the path it was asked for when a group's children are capped, and although the path has to name a group that really exists in the file, HDF5 permits a newline in a group name — so a crafted file could split one entry into two and give the second any timestamp and level it liked. ALBIS shows its own log in **View Log**, so the forged line would be read by the user; it is rendered as text, so nothing worse than deception was possible. Control characters are now escaped, by a `sanitize_log_value` sibling to the existing header sanitizer, which keeps a non-ASCII dataset name readable rather than stripping it. Reported by CodeQL as `py/log-injection`.

## [0.19.0] - 2026-09-16

### Fixed

- Gap and defective pixel counts are right on the first frame of a file. With no ROI area, the statistics panel shows the whole image, and for a freshly opened HDF5 every figure was correct except those two, which read 0 until the user stepped to the next frame. The mask arrives before any frame does — ALBIS fetches it while scanning datasets — and it is only marked available once there is a frame shape to match it against, which happened *after* the whole-image statistics had already been computed from it. The gap and defective counts come from the mask bits, so with the mask still reading unavailable they came out as none; the other figures survived because the mask only narrows which pixels they average. The frame now settles its mask before it measures itself, so the first frame reports what every later one did.

- **Clear ROI** puts the whole-image statistics back instead of blanking the panel. Clearing wipes the readouts and leaves an enabled ROI with no area — the state the panel documents as showing the whole image — but nothing recomputed it, so every field stayed at "-" until the next frame or redraw. It now refreshes in place. The two branches that render "no ROI area" share one readout function, so neither can drift from the other again.

### Changed

- Gap and defective pixels no longer count as measurements. `-1` is a missing pixel and `-2` a broken one, and including them put **Min: -2** on the statistics panel and pulled the mean down. On `testdata/in16c_010001.cbf` — 16,577 of 301,453 pixels, 5.5% of the frame — Min moves from -2 to 0, Mean from 6.204 to 6.623, Median from 4 to 5, and Std from 18.935 to 19.396. Every one of those now matches numpy over the same frame with the flagged pixels removed.

  Not a new policy so much as an existing one reaching the formats it had missed: a frame with a mask array enables the mask when one is found, so masked pixels were already out of the statistics by default. A PILATUS frame carries the same information in its values and was the only kind still averaging its module gaps. Exclusion holds in all three passes — the counting loop, the counting median and the selection median — because the median bins values relative to the smallest *accepted* one, and a skipped pixel left in would be dropped silently by the typed array and leave the median walking the wrong order statistic.

  `Total pixels` still counts the whole frame, and the gap, defective and saturated counts still account for the difference. A line profile crossing a module gap now breaks rather than plunging to -1.

  Only `-1` and `-2`, and only in signed integer frames. A frame that genuinely uses negatives keeps its real minimum, since anything below `-2` is data — so the convention cannot distort a difference image's range, only omit two of its values. A float frame is left alone entirely.

## [0.18.2] - 2026-09-15

### Fixed

- The native folder chooser says what it is choosing, in the interface's language. One English literal — "Select Auto Load folder" — titled every chooser in ALBIS, shared by five call sites, so picking a log directory, an export folder or the data root all announced themselves as autoload. Each caller now names its purpose and the dialog is titled accordingly, in all thirteen languages, and the file chooser is titled the same way.

  The interface sends a *purpose* and a *language*, both looked up in fixed sets, and the backend reads the title out of the same locale catalogues the interface uses. Sending the localized text from the browser would have been less code and a command-injection hole in three interpreters: the title is handed to PowerShell, AppleScript and zenity. Nothing a client sends reaches any of them.

  Fixing the AppleScript escaping came with it. It escaped the double quote but not the backslash, so `a\"` became `a\\"` — which AppleScript reads as an escaped backslash followed by the *closing* quote, ending the string early. Not reachable before, since every prompt was a literal, and not reachable now, but it is the kind of thing that stops being unreachable quietly.

- Gap and defective pixel counts are real for CBF, TIFF and EDF frames. They read the mask array and nothing else, and `/api/mask` only answers for HDF5 — so for every other format the panel reported "Gap pixels 0, Defective pixels 0" whatever the frame held. A PILATUS CBF marks an inter-module gap `-1` and a bad pixel `-2` in the pixel data itself, which is also the convention ALBIS's own exports write. `testdata/in16c_010001.cbf` holds 16,558 gaps and 19 bad pixels, 5.5% of the frame, all of it reported as none.

  Those two values are now counted where there is no mask to consult, in both the whole-image figures and an ROI's, from one shared definition so the two cannot disagree. Only for signed integer data: an unsigned frame cannot hold either value, and a float frame is not this convention — a flatfield or an averaged frame may hold exactly -1.0 as a real measurement, and reading that as a defect would invent detector faults. Where a frame does have a mask, the mask still decides, because a frame with a mask is being told authoritatively and `-1` in it is a measurement.

- The folder chooser opens in front of the browser on Windows. ALBIS runs its backend windowless and launches the picker with `CREATE_NO_WINDOW`, so the PowerShell process showing the dialog owned no window — and Windows makes no promise about the foreground in that case. It opened *behind* the browser, invisible, with the interface apparently doing nothing. The dialog is now owned by a window that is topmost and activated, and invisible itself: 1×1, fully transparent and off the taskbar. Both pickers were affected, the folder one and the file one.

- Settings shows the data and log folders it is actually using. Both keys default to an empty string, and empty is not a missing value — it is a rule: work the location out at start, from whether this is a packaged build and where the config file sits. The dialog showed the configured value, so on a default install it showed nothing twice, for paths that plainly existed. The backend now reports what it resolved and the field shows it as a placeholder, with the full path on hover.

  A placeholder rather than filling the value in, which would look the same and then pin the path on the next save — freezing a location that is meant to follow the installation. Move ALBIS, or open it with a different config, and a pinned path would still point at the old one. Choosing a folder with **Browse** still writes a real value, because that is the point of choosing one.

## [0.18.1] - 2026-09-15

### Fixed

- Double-clicking a file on macOS opens it, and opens one window doing so. Both halves of that were wrong in 0.18.0, in different ways, and a tester found both within minutes.

  With no ALBIS running, the file was dropped and an empty viewer opened. macOS does not put a document's path on `argv`: it sends an Apple Event, and on a cold launch that event arrives while ALBIS is still starting its server — long before there is an application delegate to receive it. The bundle now enables PyInstaller's `argv_emulation`, which catches the event in the bootloader before Python starts and appends the path to `argv`, where the launcher's positional argument already handled it. Verified against a real bundle: a document opened through Launch Services now reaches the launcher, filename with a space and an ampersand intact.

  With ALBIS already running, the file opened — next to a second, empty window. Opening a document on a running application delivers two things, the activation and the document itself, in either order, and the activation was opening the viewer immediately. When it won the race it opened a window with nothing in it, and the document then opened one of its own. The plain open is deferred now, by less than anyone can perceive on an ordinary Dock click, so the document event can cancel it first.

## [0.18.0] - 2026-09-15

### Added

- Detector images open in ALBIS from the file manager. Double-clicking an `.h5`, `.hdf5`, `.cbf`, `.edf`, `.tif` or `.tiff` file opens it, on all three platforms, and if ALBIS is already running the file opens in the instance that is running rather than starting a second server. The launcher takes a file path as a positional argument, which is what each desktop environment substitutes into the command it registers, and passes it to the interface in the URL fragment — never sent to the server, so a local path stays out of the access log.

  `.cfg` and `.cbf.gz` are deliberately not registered. `.cfg` is the extension half the software on a workstation uses for its own configuration, and claiming it would take over files that have nothing to do with ALBIS. `.cbf.gz` cannot be registered at all: every desktop environment keys associations off the last extension, so there is nothing to claim but `.gz`, and an image viewer that opened every gzip archive on the system would be a bug. Both still open through **File → Open**.

  On Windows the installer offers it as a checkbox and adds ALBIS to the *Open with* list rather than taking the extension over. Since Windows 10 an installer cannot silently become the default handler anyway, so overwriting one only breaks whatever held it — usually HDFView or a Python install, which on a detector workstation the user still wants. The entries go under `HKEY_CURRENT_USER`, matching the per-user install, so no administrator rights are needed, and uninstalling removes ALBIS's own value from each extension's handler list without disturbing the others.

  On macOS the bundle declares the types, and the launcher's application delegate gained `application:openFiles:` — macOS never re-launches a running application to open a document, it sends an Apple Event, so argv is empty and without this the app would come forward and open nothing. CBF and EDF are exported as ALBIS-scoped types since nothing else declares them; `public.tiff` and `org.hdfgroup.hdf5` are imported rather than redefined, which is how Launch Services ends up with two definitions of one identifier and picks the wrong handler.

  On Linux the desktop entry declares the MIME types and gained the `%f` field code, and the installer registers media types for CBF and EDF, which have none anywhere — without them a file manager has nothing to match those files against.

  The same list is spelled out in four places no compiler checks against each other, so `backend/file_associations.py` holds it and `tests/test_file_associations.py` asserts the four agree. Adding a format there fails until it is registered everywhere, which is the only way this stays honest: three of the four cannot be exercised on a macOS development machine.

### Changed

- The "data files are missing" message is short, and it is translated. It arrived as one long English sentence that wrapped to three lines across the splash screen, and stayed English in all thirteen languages. `/api/datasets` now answers with a code and the counts rather than prose — the shape the SIMPLON failure detail already used — so the interface composes the sentence in the user's own language: "5,000,000 linked data files are missing (e.g. tem_burnin_D036347_data_3150998.h5). Copy them into this folder." The `message` field keeps a fuller English line for the log and for anything reading the API directly, which is where the secondary counts now live. The example filename is a translated fragment appended only when the server names one, because a group of broken soft links reaches this point with a count and no filename at all.

  Two things surfaced while fixing it. `fetchJSON` turned an object `detail` into its message with `String()`, so any endpoint answering with a structured failure — this one and the SIMPLON probe — showed the user "(\[object Object\])"; it now reads `message` and passes the rest to the caller as `detailData`. And the splash decided whether to keep the loading spinner turning by searching the status text for "ready", "failed", "error", "done" or "complete" — words no translation carries, and which this message does not contain even in English, so a failure would have been reported with a spinner beside it. A caller that knows it is reporting a failure now says so, and only the rest still guesses.

  `.splash-sub` also gained a `72ch` measure. Every other status is a few words; this one explains itself, and unbounded it ran the full width of the viewer — on a wide monitor, a single line metres long.

### Fixed

- A master file whose companion data files are missing says so, instead of taking the viewer down with it. A colleague's ARINA burn-in master was written one companion file per frame — `nimages=1000 x ntrigger=5000`, so `/entry/data` held 5,000,000 external links — and had been downloaded without any of them. The file was not corrupt; HDFView died on it too, which is what made it look that way. Opening it in ALBIS now takes about two seconds and reports which data files are missing, naming one to look for.

  Three separate costs, each measured on that file. Iterating the group by name made libhdf5 order the whole link table before yielding anything: the *first* name took 122 s, every name after it was free. `/api/datasets` then spent ~213 s in `resolve_external_path`, which stats the filesystem once per link — six minutes of work to report nothing found. And the file inspector modelled every child, 5,000,000 dicts plus as many response models, 7.2 GiB and an 800 MB response, which is the crash. Group listings now stop at 10,000 children and report the group's real size alongside them; past the cap the sample is taken in the file's own heap order, which needs no ordering pass at all. The inspector shows a trailing "showing 10,000 of 5,000,000" note rather than a listing that looks complete.

  The diagnosis the user got was also wrong twice over. `Group.get(..., getlink=True)` returns its default when `name not in group`, and on some libhdf5 builds `__contains__` resolves the link — so a *dangling* external link reads back as `None`, fell through to the hard-link branch and raised there, one `Skipping node ... identifier is not of specified type` per link. Five million WARNING lines is its own denial of service, so skips are now counted and logged once per walk, and a link that reads back as `None` is classified from the link table directly, which never follows the link and so answers the same on every build.

  A partly-downloaded master still opens and still shows the frames that arrived: the check asks whether the group that should hold the frames produced anything, not whether any link was missing. That distinction matters because a master carries 2D calibration arrays — `flatfield` and `pixel_mask` — so "the file has no images" was never true of one, and ALBIS used to open an orphaned master and display its flatfield.

  Data files that are present but will not open are reported as that, not as missing. By the time a link's target is opened its path has already been resolved, so it existed and sat inside the data root — a failure there means no descriptors left, no permission, or a mount that dropped out. "Copy the linked data files into the same folder" is the wrong advice for files that are already in it.

### Changed

- A TIFF written by **Series Operations** carries a header at all. That service has its own writer and called `write_tiff(path, arr)` with no metadata — its dependency's type did not even accept any — so summing a PILATUS series produced a TIFF stating only that ALBIS made it. It now borrows the export service's metadata readers rather than keeping a second copy, and the summed TIFF states the detector model, serial and location, pixel size, sensor thickness, tau, threshold setting, gain, wavelength, incident energy, detector distance and beam centre.

  The per-exposure fields are deliberately dropped rather than carried: a sum of ten one-second frames is not a one-second exposure, its values can exceed the per-frame count cutoff, and it spans a wedge of rotation rather than a single step. So `Exposure_time`, `Exposure_period`, `Count_cutoff`, `Start_angle`, `Angle_increment` and the frame timestamp are omitted, and the header says which operation combined how many frames and that those fields are absent because they do not describe a combined frame — silence would have read as "unknown" rather than "not applicable".

- Exported TIFFs carry the same header as exported CBFs. The `ImageDescription` tag held only the three provenance lines; it now holds the full header text, so a TIFF states the detector model, serial and location, the timestamp, pixel size, sensor thickness, tau, count cutoff, threshold setting, gain and the rotation angles — none of which the DECTRIS private tag has a slot for. They went into the standard text tag rather than new private tag ids, because those ids are DECTRIS's numbering and a collision with a real assignment would have their software misread ALBIS's files; `tifffile`, PIL and ImageJ all surface `ImageDescription`. Reading a TIFF back now merges both sources instead of returning whichever answered first — the private tag wins any field they share, and the text supplies the rest, where before picking one threw away the other half.

- A summed or averaged HDF5 output keeps the source's detector and beam metadata. `_copy_h5_metadata` copied a group's *attributes* and not its datasets, so everything a NeXus writer states as a dataset was dropped: the detector description, `sensor_thickness`, `count_time`, `frame_time`, `saturation_value`, and the beam's `incident_wavelength`. Scalar and short datasets under `/entry/instrument/detector` and `/entry/instrument/beam` are now copied with their `units`, while the pixel mask and any bulk array are left behind — a summed output has its own masking applied, and the mask describes the source frames. Geometry corrected in ALBIS is still written afterwards and still wins over the source's stale copy.

- Exported CBF headers keep what the source stated. `_parse_pilatus_header_text` read five fields — pixel size, beam centre, distance, wavelength, energy — so converting a PILATUS frame silently dropped the rest of its miniCBF header: detector model, serial and location, the acquisition timestamp, sensor thickness, exposure time and period, tau, count cutoff, threshold setting, gain setting, start angle and angle increment. It now reads all of them, and the writer gained the four lines it was missing (timestamp, `Tau`, `Threshold_setting`, `Gain_setting`). Against `testdata/in16c_010001.cbf` the exported header now restates sixteen of the original's twenty lines, where it used to manage six.

  `Threshold_setting` is the one that mattered most and was the oddest gap: it was already carried in the export metadata for TIFF and HDF5 sources and simply never written, so a multi-threshold frame lost the number saying which channel it was. Where a source carries several thresholds the frame's own channel is selected by its 1-based index; if that is unknown the line is omitted rather than guessed, because naming the wrong channel is worse than naming none.

  Four kinds of line are deliberately still dropped. `N_excluded_pixels`, `Excluded_pixels`, `Flat_field` and `Trim_file` describe corrections applied to the raw pixel array, and an export has already substituted `-1` for masked gaps and `-2` for bad or saturated pixels, so carrying them would describe an array that no longer exists. `Image_path` is dropped because the provenance line records the source file's name and not its directory, and carrying the path would put back exactly what that avoids.


### Added

- **Browse** buttons beside the two folder paths in Settings — the log directory and the data root — opening the operating system's own folder chooser, the same one the image and export paths already use. Typing a path into a settings field meant getting it exactly right with no feedback until the next restart, and these two decide where ALBIS reads data from and writes its logs to, so a typo in either was discovered late and confusingly. A dismissed chooser leaves the field untouched, and the trailing separator is stripped so the same folder does not end up spelled two ways across the config.


### Fixed

- Pixel value labels stay inside their pixel. At a 50× view of a detector counting around 3.6e6, the seven-digit labels ran across their cell borders into one another with the format on **auto** — and the abbreviation to `3.7M` that should have prevented it existed already and was simply never reached. The character budget divided the cell width by a flat 5.6 px, but the label font caps at 13 px, so past roughly a 25 px cell the budget kept growing while the glyphs did not: at 50 px it allowed eight characters where six fit. The budget is now derived from the font actually in use and from the measured advance of the widest digit (`8`, 0.6187 em in the interface font, constant across sizes), and the drawing code takes its font size from the same helper so the two cannot drift apart again. Below about a 20 px cell a seven-digit count still cannot be shown at any abbreviation and no label is drawn, which is unchanged and remains better than one that overruns.


### Added

- **File → Duplicate Window** (`⇧⌘N`) opens the current image again in a second window, set up the way the first one is: frame and threshold, colour map, contrast, zoom and position, mask, resolution rings, spot finder and ROI. `New Window` keeps its old meaning and still opens an empty viewer. The duplicate starts independent rather than linked, because the usual reason to duplicate a view is to make the two differ; the toolbar link control still joins them on request.

  Only what a fresh page load cannot work out for itself travels. Decoded frames, masks and histograms do not — the new window fetches its own. Neither does anything sized to a window: a copied render offset would place the image somewhere it does not belong in a window of a different size, so the view is carried as an image-space centre plus a zoom, which is what the link control already exchanges for the same reason. The snapshot passes through a single-use `localStorage` slot named by a nonce in the URL fragment, so no filesystem path reaches the address bar, the history, or anything that logs `location.href`; the slot is deleted as it is claimed, and a slot whose window the browser blocked is swept rather than left behind.

  A live source cannot be duplicated, and the entry greys out saying so: `state.file` holds a display label rather than a path for SIMPLON, JUNGFRAUJOCH and pushed frames, and those frames arrive on a stream only the original window is subscribed to. This is deliberately its own availability rule and not an alias of the image-export one, which is satisfied in exactly that situation.


## [0.17.1] - 2026-09-11

### Fixed

- A locked HDF5 file is no longer reported as a corrupt one, and now opens. `h5py` refuses a file it cannot lock with `BlockingIOError: [Errno 35] ... unable to lock file` — not one byte has been read, so the file is very probably fine — and ALBIS reported that as "not a readable HDF5 file (it may be incomplete or corrupt)", sending the user looking for damage to data that was not damaged. It happens when another process holds the file (a filewriter still running, another viewer, a crashed process whose handle has not been reaped) or when the filesystem cannot take POSIX locks at all, which is routine on the network mounts a beamline serves data from. The existing SWMR retry only covers a writer that opted into SWMR, so neither attempt succeeded. There is now a third, last-resort attempt with file locking disabled — a viewer that will not open a readable file is worse than one that reads it unsynchronised, and for a finished file there is nothing to synchronise with. It is logged at warning level, and if even that fails the error names the lock and says the file is not damaged.

- An HDF5 file whose superblock will not decode no longer escapes as a 500. The first open fails with `OSError` and the SWMR retry with `RuntimeError`, which nothing caught, so a truncated file produced an unhandled traceback instead of the 422 the handler was written to give. The retry's incidental failure mode also no longer replaces the first attempt's accurate diagnosis for callers outside a route.


### Changed

- Peak markers thin as they multiply. The shipped default is 100 peaks, and at that density each marker's dark contrast halo merged with its neighbours' into a wash over the diffraction it was annotating. The stroke weight now tapers with the count while the radius does not — the radius is the only thing on screen saying how big the spot is, so it has to keep tracking the footprint. Half the halo's weight is held absolute rather than tapered, so a marker never loses the guard that lets it read on a light frame, and an export does not thin at all: a GIF has no partial alpha to carry a thinned stroke, and the reason to thin — a view being panned and scrutinised — does not apply to a fixed artefact.

- Resolution-ring labels place themselves clear of the ROI. They already avoided each other and the beam-centre marker; the ROI is drawn on its own canvas but shares the screen, and a d-spacing sitting on top of an ROI edge was the remaining collision. Deliberately a *preference*, not a veto: a circular ROI snapped to the beam centre (one click) encloses whole rings, and refusing to draw an enclosed label would leave an unlabelled ring beside labelled ones — which invites reading the wrong d-spacing off the wrong ring, and that number ends up in a figure caption. A label with nowhere clear is drawn on the ROI's translucent fill instead. Moving the ROI now also redraws the labels, which it did not at first.

### Fixed

- Controls no longer show two tooltips at once — again, and this time for the right reason. The previous fix took the native `title` away when our own bubble appeared, which is `HELP_DELAY_MS` (1000 ms) after the pointer arrives; browsers start their own tooltip timer on the same event and paint at roughly half that, and removing the attribute from under a tooltip already on screen does not retract it. The folder-browse button showed "Browse and select a source folder." with the browser's "Browse folder" beside it. The attribute is now taken on `mouseover`, before the browser's timer can fire. Two adjacent holes went with it: a control the pointer left for a nested one was never given its title back, and a title re-applied by a language change mid-hover was overwritten by the stashed one.

- A box ROI's reserved region no longer falls a pixel short of the rectangle drawn. Box ROIs are inclusive in pixel indices, so the drawn boundary extends one full cell past the maximum index.


### Changed

- The About dialog states the author's affiliation, the licence and how to cite ALBIS. `CITATION.cff` has always declared `DECTRIS AG` and an archived concept DOI, and `GOVERNANCE.md` names the MIT licence as the one thing a facility can rely on — but none of that was visible in the application, so a reader deciding whether they may use ALBIS, or wanting to cite it, had to go and find the repository. The formats card also read "HDF5, TIFF, CBF, EDF" while `/api/image` has always accepted MYTHEN `.cfg`/`.dat` as well. A test now holds the card to the extensions the route actually branches on, the affiliation to `CITATION.cff`, and the DOI to the one in the README.

### Fixed

- ROI profile plots no longer pad their axis below zero. The 3% headroom was applied symmetrically, so a profile of photon counts whose minimum was 0.18 was labelled down to -1.9 — an axis region the quantity cannot occupy, which reads as the baseline dipping negative. The clamp that already existed for logarithmic scales now applies whenever the data itself is non-negative, and a profile that really is negative keeps its negative axis: a PILATUS frame writes -1 for a module gap and -2 for a bad pixel, and an ROI covering those has a genuine negative minimum the axis must still show.


## [0.17.0] - 2026-09-11

### Added

- The GIF export can draw the overlays. **Include overlays** in the export dialog renders the resolution rings and the spot-finder markers into every exported frame; it greys out when neither is switched on. The spot finder re-runs on each exported frame rather than freezing the markers from whichever frame happened to be on screen — a marker that stays put while the diffraction underneath it moves is worse than no marker. The overlay drawing itself is now one module shared with the viewer, so the GIF and the screen cannot drift apart, and it handles anisotropic pixels in both: an exported frame is unstretched, so a ring that is a circle on screen is drawn as the ellipse it physically is.

- Golden decode tests over the real detector files in `testdata/`. Ten PILATUS CBFs and a DECTRIS EIGER2 TIFF have sat in the repository unread while every other fixture in the suite was built by numpy and h5py, so nothing exercised a byte-offset stream or a private DECTRIS TIFF tag — the two places a dependency bump could change a displayed number without changing a line of ALBIS. The CBF pixels are now checked against a reference byte-offset decoder written from the specification, its metadata against the numbers in the file's own header text, and its integrity against the `Content-MD5` the file carries; the TIFF's private-IFD fields are pinned. A one-row shift, a transposed axis and a dropped sign were each confirmed to fail the new tests.

### Changed

- The interface is set in one typeface, and it is bundled. `body` named a font stack led by Avenir Next, but `font-family` does not inherit into form controls — the user-agent stylesheet wins — and there was no reset anywhere in 6209 lines of CSS. So every panel row put a styled `<span>` label eight pixels from an Arial `<select>`, and the `:lang(ja)`/`:lang(zh-CN)` stacks never reached a dropdown at all. The app was literally set in two faces. It now ships Inter 4.1 as `frontend/vendor/InterVariable.woff2` (OFL-1.1, upstream's `web/InterVariable.woff2` byte-for-byte) with `system-ui` behind it, a reset that inherits the family into controls, and `font-optical-sizing: auto` — Inter carries an optical-size axis and almost all of this interface is set between 10px and 13px, which is the end of that axis it exists for. Bundling rather than resolving from the system also means a beamline Linux box renders the same as a Mac; it used to fall through to Arial.

- The frame is centred in the part of the canvas you can actually see. In canvas-first mode the side panel is `position: absolute` over the canvas, but the zoom and fit maths measured `canvasWrap.clientWidth`, which still counts the strip underneath it — so the image was centred on a region whose right ~360px was occupied, sliding it under the panel and leaving an equal band of empty background on the left. The offset now subtracts the panel's measured overlap, and opening, closing or dragging the panel re-centres.

- The cursor readout no longer shuffles as it updates. `.cursor-overlay` is rebuilt on every pointer move and had proportional figures, so a "1" was narrower than a "0" and the whole label changed width while you swept across the frame. The ROI statistics and the footer pills already set `tabular-nums`.

- Canvas text and DOM text name the same family. Six modules each carried their own `ctx.font` literal — a 2D context takes a shorthand string, not a custom property — and they had drifted: five said "Avenir Next", the ring labels said "Avenir", the pixel labels said "Lucida Grande". They now come from one `canvasFont()` helper, and a redraw is scheduled once the bundled face is usable, because canvas text does not re-flow when a `font-display: swap` face arrives the way DOM text does.

- `GOVERNANCE.md` states where the project is going, not only where it is. ALBIS is to become DECTRIS-supported and move to a DECTRIS organisation, and Windows releases will be signed by DECTRIS USA Ltd — which makes the publisher Windows shows read as DECTRIS regardless of what the documentation says, so the documentation now says it first. It also records the three things coupled to the repository path that a transfer breaks quietly, chief among them that every installed binary asks the current URL for its update check.

### Removed

- The ALBIS wordmark in the top-right of the menubar. It was the only decorated string in the working chrome — 800 weight, a one-off `#8ac5ff` that was not the accent token, uppercase, and a blue glow — and it named the application in a window whose title bar, splash, About dialog and Versions chip all already do. Nothing referenced it.

### Fixed

- Windows signing no longer fails inside the installer build. `sign_windows.ps1` wrote the Azure signing metadata with `Set-Content -Encoding UTF8`, and Windows PowerShell 5.1 takes that to mean UTF-8 *with a byte order mark* while PowerShell 7 does not. The signing dlib parses that file with `System.Text.Json`, which rejects a BOM outright — `'0xEF' is an invalid start of a value`. So signing succeeded from the workflow step, which declares `shell: pwsh`, and failed a few seconds later inside Inno Setup, which shells out to `powershell.exe`: same script, same inputs, different host. `smoke_windows_installer.ps1` wrote its config the same way, and `backend/config.py` opens that with `encoding="utf-8"`, so it would have failed the same way for the same reason. Both now write through an explicit BOM-less encoding, and a test rejects the pattern in any `scripts/*.ps1` — CI cannot catch this by running the scripts, because CI runs pwsh.


- The GIF export progress bar stays full when the export finishes. It reset to zero and "Idle" in the same `finally` that runs after a cancellation or a failure, so a successful export ended by appearing to undo itself — and the bar is the only thing on screen that says the encode reached the end. Cancelled and failed runs still reset, because for those the bar genuinely represents nothing.

- A summed HDF5 output says which frame-index base it uses. `sum_start_frame` and `sum_end_frame` index the source dataset and are 0-based like the array they index, while the exported TIFF filenames and every progress message count from 1 — and the `range` mode's own parameters are 1-based too. Every one of those is defensible alone; together, with nothing stating which was which, they are an off-by-one waiting to reach a figure caption. The datasets now carry `index_base` and a description saying so.

- A failed or cancelled series operation no longer leaves a partial output file. The HDF5 branch opened the final path, created the dataset at full shape and filled it frame by frame, checking for cancellation inside that loop — so pressing Cancel closed a half-written `.h5` sitting at the finished name, indistinguishable from a real result, and the path was discarded rather than recorded. The file is now written beside the target and renamed on success, the same way the config save already worked.

- The metadata panel no longer sticks on "Loading metadata…". `setLoading(true)` was switched on before the request and off only on the success path, so an unreadable dataset left the spinner up for the rest of the session. The failure was also written into the footer without a tone, so no toast was raised, and it was rethrown into a call site with no `catch` — the dataset dropdown — making it an unhandled rejection too.

- `/api/upload` and `/api/remote/v1/frame` no longer block the event loop. Both were `async def` while doing synchronous work: the upload ran a read/write loop over the whole file with nothing to await, and frame ingest decoded inline. Every other request, including the interface's own polling, waited behind them — so the window appeared to freeze during a large upload. As plain `def` handlers Starlette runs them in a threadpool, which is what the other 46 routes already did.

- Controls no longer show two tooltips at once. The side-panel button drew ours reading "Toggle the side panel open or closed (M)." with the browser's own "Open side menu (M)." underneath it. The startup pass did strip `title` from every element carrying a managed hint, but only when it ran: `applyPanelState` re-sets that button's title on every call, and i18n re-applies every `data-i18n-title` on each language change, so the attribute came straight back. Six controls showed two different sentences and seven more showed the same sentence twice. The attribute is now taken away for the lifetime of the hover and put back afterwards, which holds whatever re-adds it — and, unlike the old permanent strip, leaves the native tooltip working for anyone who has switched tool hints off, who previously got no tooltip at all on those controls.

## [0.16.0] - 2026-09-10

### Added

- `GOVERNANCE.md` and `SUPPORT.md`. ALBIS ships a `CITATION.cff` and an archived DOI, which invite facilities to depend on it and to cite it, while every commit in its history comes from one person — so the bus factor, the relationship to DECTRIS, what a reader can and cannot rely on, and what happens if the maintainer stops are now written down rather than left to be inferred. `SUPPORT.md` says where to ask, what to include, and what response is realistic.

- A CodeQL workflow analysing Python and JavaScript. `security.yml` audited dependencies but nothing looked at the code, which is what reads arbitrary files from disk, parses untrusted HDF5 and CBOR, and renders detector metadata into the DOM.

- Release provenance and a bill of materials. Every published artifact carries an `actions/attest-build-provenance` statement recording which workflow at which commit produced it, and a CycloneDX SBOM ships beside it — the desktop builds bundle their own interpreter and every wheel, so what is inside a download is not answerable from the repository alone.

### Security

- A page the user visits can no longer make ALBIS talk to a detector. `GET /api/simplon/monitor` defaults to `enable=true` and then sends a `PUT` to the detector's `config/mode`, but only its `POST` twin `/api/simplon/mode` was guarded against cross-site requests — so a cross-site `<img src>` could route around that guard with no preflight and no need to read the response. On a beamline LAN the hosts reachable this way are detector control APIs. `/api/simplon/monitor`, `/probe`, `/mask` and `/api/jfjoch/probe` are now guarded like the state-changing routes; the interface polls them same-origin and is unaffected.

- The SIMPLON address and API version can no longer steer the request off the SIMPLON API. Both are interpolated into the outgoing request path. The version was only trimmed of leading and trailing slashes, so an interior `../` survived and `1.8.0/../../../admin/shutdown?x=` reached `/admin/shutdown` on the detector once the caller appended its own suffix; it is now required to be a dotted number. The address kept the same power through a `..` segment, and a query string or fragment swallowed the appended path entirely, sending the request to `/` instead. A path prefix is still accepted, for a detector behind a reverse proxy; a traversal segment, query, fragment or embedded credentials are not.

- A release from a tag refuses to publish unsigned Windows or macOS artifacts. The Authenticode check only ran `if ($windowsSigningConfigured)` and the macOS verification step was gated on the very secrets it polices, so an empty credential set skipped both checks rather than failing them — a dispatch build confirmed it, producing an unsigned Windows installer on a green run while README.md tells users the builds are signed. Credentials remain optional for `workflow_dispatch`, so a fork can still build unsigned.

- A crafted HDF5 file can no longer read files outside `data.root`. `allow_abs_paths: false` is documented in the Dockerfile and the Power User Guide as the reason a deployment cannot browse the filesystem around it, and `resolve_external_path` enforced that for h5py-level external links. Two storage mechanisms name files below h5py and so never reached it: external raw-data storage (`H5Pset_external`) and virtual dataset sources, both resolved by libhdf5 itself on read. A crafted `.h5` placed inside the data root could therefore name any file the server process could open and have its bytes returned — as pixels from `/api/frame`, as a JSON preview from `/api/hdf5/value`, or streamed as a CSV download. Both mechanisms are now confined the same way external links are, at the two chokepoints every read passes through, and the four inspector routes resolve their node through `resolve_node` instead of indexing `h5[path]` directly, which skipped the checks entirely. Confined rather than forbidden: a virtual dataset whose sources sit beside it inside the root is ordinary detector output, and a filewriter2 master stitching a series together keeps working.

### Fixed

- Keyboard focus can move again. `Tab` was bound to play/pause with an unconditional `preventDefault()`, evaluated before the guard that exempts form fields and with no check for `Shift`, so focus could not reach any of the roughly 265 controls in the main window and `Shift+Tab` did nothing either — a WCAG 2.1.1 failure across the whole interface. `Tab` still starts and stops playback, but only when focus is not already on a control, which is the case whenever the image itself has focus. The keyboard reference in README.md now states that condition.

- The focus indicator is visible. `--focus-ring` was a 34%-opacity accent that composited to 1.83:1 against the side panels and 1.39:1 against the toolbar, against the 3:1 that WCAG 1.4.11 asks — and it is the only focus affordance for around thirty control classes, each of which suppresses the native outline. Full-opacity accent alone still measures only 2.49:1 on the toolbar blue, so the indicator is now a dark inner ring inside an accent outer ring, whose own edge measures 7.42:1 and travels with it whatever sits behind. Two controls that carried their own weaker rings now use the shared token, and the analysis switches — a zero-sized transparent checkbox behind a styled track — show a ring on the track.

- The three analysis feature switches say what they are. Each is a `<label>` containing only the checkbox and a decorative track, so the accessible name computed to nothing and a screen reader announced the on/off control for ROI statistics, resolution rings and peak finding as an unnamed checkbox. They now take their name from the section title, translated in all thirteen languages.

- A collapsed panel section no longer holds keyboard focus. Collapsing hides the content with `max-height: 0` alone, so its controls stayed in the tab order while `aria-hidden="true"` told assistive technology they were not there; focus could land in a zero-height clipped region on a node screen readers had been told to ignore.

- The documented way to run ALBIS from source works. `python backend/app.py` was the first executable line of CONTRIBUTING.md's quick start and appeared in six places across three documents, and it had been broken for roughly seven releases: running a module of a package as a script leaves it without a parent package, so its relative imports fail before anything is served. Nothing that ships was affected — the launcher, the Docker image and the PyInstaller bundle all import `backend` as a package — which is precisely why nothing caught it. The quick starts now use `python albis_launcher.py`, with `python -m uvicorn backend.app:app` documented for the backend alone, and `python -m backend.app` works as well now that its Uvicorn target names the module rather than a bare `app:app` that only resolved with `backend/` on `sys.path`. The dual-import scheme that existed to support the broken command — eleven `try`/`except ImportError` blocks and 239 lines of duplicate imports, each marked `# pragma: no cover` and therefore invisible to the coverage gate — is gone, leaving one import path per module. New subprocess tests launch each documented command and wait for `/api/health`, which is the only way this class of breakage is visible: every other test imports the app object directly.

- Resolution is no longer reported from a guessed beam centre. When a file carries no beam centre and none has been typed, the ring parameters substitute the image midpoint, so the coordinates are always finite and could not be used to detect the substitution. The overlay layer already respected the `centerKnown` flag — it is why the beam-centre marker stayed hidden — but the numeric path never consulted it, so peak tables and ROI radial profiles reported Ångström d-spacings measured from the midpoint, and exported them to CSV, looking exactly like calibrated ones. A real beam centre sits tens to hundreds of pixels away. Both guards now check it, and the value appears once a centre is known; the rings still draw at the default centre, which is what makes dragging it into place possible.

- An undeclared detector distance between 0.5 and 10 is no longer read as millimetres. The magnitude fallback in `to_mm` broke metres from millimetres at 0.5, which is inside the range where ordinary MX and SAXS camera lengths live — 0.8 m was read as 0.8 mm, rescaling every d-spacing derived from it by a factor of a thousand. The break is now 10, matching `image_formats._distance_to_mm` and `jungfraujoch_preview._to_mm`, which have always used it. Those two disagreed with each other at exactly 10; all three are now inclusive, so the same file yields the same distance whichever path opens it.

- MYTHEN counts-only frames keep every channel. The layout was chosen from the parity of the token count, and every real module has an even channel count, so a counts-only frame always took the `<channel> <count>` branch instead: half the channels were dropped, the survivors shifted to the wrong index, then zero-padded back to full width so the shape still looked correct. The counts-only fallback the code described could never be reached. Layout is now decided by the channel count declared in the `.cfg`, or by the shape of the first column when it carries none.

- Six plural strings rendered non-words in shipped locales — `3 Übereinstimmunges` (de), `3 file scrittoi` (it), `1 bildrut` (sv), and frozen verb agreement in `Se detectaron 1 pico` (es) and `Detectados 1 pico` (pt).

- The three "Debug:" entries in the command palette are named for what they do. They are the native file dialog, the folder browser and a `.expt` geometry opener — ordinary actions, shipped to every desktop install under a developer label.

- Four `<select>` elements in the file browser carried hardcoded English `aria-label` attributes that overrode their own translated `<label>`, so a screen reader announced them in English in all thirteen languages.

- The documented Linux requirement was stricter than the build. The README asked for `glibc 2.38+` while CI builds on Ubuntu 22.04 and asserts a `2.35` floor, turning away Ubuntu 22.04 and Debian 12 users who could already run it.

- `.nvmrc` pinned Node 20 against an `engines` floor of 22.22.2 with `engine-strict` on, so `nvm use` followed by `npm ci` — the first commands in CONTRIBUTING.md — failed with `EBADENGINE`.

### Changed

- `hc` and the Bragg conversion live in one place per language. The constant was written out in nine files and the conversion in four; a refinement or an edge-case fix in one copy would have left the resolution rings and the peak table quietly disagreeing.

- Locale dictionaries are no longer fetched with `cache: "no-store"`, restoring the bodyless 304 the static handler was tuned for.

- `package.json` declares `"MIT"` rather than `"SEE LICENSE IN LICENSE"`, so licence scanners and GitHub's own detection stop reading the frontend as unknown-licence.

- Pydantic models use `ConfigDict` instead of a class-based `Config`, which Pydantic v3 removes, and pytest now treats warnings as errors.

- The CI, Security and Docker workflows declare least-privilege `permissions: contents: read` at the top level.

- `scripts/setup_branch_protection.sh` requires the status checks CI actually reports: `py3.13` across all three runners, plus Frontend Lint. It asked for a `py3.10` context that could never appear.

- `frontend/ressources/` is spelled `frontend/resources/`.

- The checks CONTRIBUTING.md asks contributors to run are the checks CI runs, and a test now holds them to it. The documented pytest command did not run at all: it set `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1` without `-p pytest_cov`, so pytest exited with `unrecognized arguments: --cov=backend`. It also gated coverage at 50 against CI's 77, and its ruff invocation omitted `albis_launcher.py`. The block had already been hand-patched twice and drifted again, so the parity is now asserted against `ci.yml` rather than maintained by hand.

- Locale parity is enforced rather than reported. `npm run review:i18n` prints a report but returns 0 unless `--strict-untranslated` is passed, and that mode fails on 313 legitimate carryovers, so it could not gate anything. A test now asserts what actually breaks the interface: every locale carries exactly the keys `en.json` does, every interpolation placeholder survives translation, and no value is empty or a non-string.

- A SIMPLON API version the backend refuses is reported as a bad version rather than a bad address. The probe maps every 400 to "that address cannot be used", so the new rejection for a malformed version told the user to fix the hostname they had just typed correctly. The version is now checked in the interface first, mirroring the backend rule the way the URL normaliser already does.

- The pre-commit `black` hook covers the same paths CI checks. It had no filter, so it also reformatted `backend/`, which CI does not check and which is not currently black-clean — a contributor who touched one backend file got fourteen of them rewritten at commit time.

- The Code of Conduct names a private reporting channel. It previously asked people to report harassment "via the GitHub issue tracker" — in public, where the person being reported would read it. Reports now go to the maintainer's address, already public in `CITATION.cff`, with an acknowledgement window, a confidentiality commitment, four graded responses, and an explicit note that a single-maintainer project has no separate body to appeal to.

- `SHA256SUMS.txt` is signed with the same GPG key as the Linux artifacts, and a tag release refuses to publish without the signature. An unsigned checksum file only proves the assets match each other; anyone able to replace an asset can replace the list beside it.

- `backend/` and `albis_launcher.py` are black-formatted and CI checks them. The pre-commit hook had no file filter while CI checked only `tests`, `scripts` and `test_scripts`, so a contributor who touched one backend file had fourteen of them reformatted under them at commit time. Both scopes now agree.

- The release workflows follow least privilege. `contents: write` and `id-token: write` were granted to every job; they are now `contents: read` at the top, with the two jobs that need more declaring it.

- Keyboard focus is released after a toolbar button is clicked with a pointer, so `Tab` keeps working as play/pause. Making `Tab` yield to focus traversal fixed a trap across the whole window, but meant pressing the toolbar's own play button disabled the shortcut until focus moved elsewhere. A keyboard activation still keeps focus, which is the same rule pointing the other way.

- The file browser's focus ring is drawn inward again. The two-tone ring is outset, and an outset ring on a full-width row inside an `overflow: auto` scroller is clipped along the edge it is nearest — exactly when a keyboard user needs to see it. Same two tones, same 7.42:1 at its own edge.

- The three analysis switches are named for what they do rather than repeating the section title a screen reader has just announced.

- `anyio` is pinned. Starlette allows `anyio<5` unbounded, and 4.15 began deprecating the `anyio.abc.*` aliases its own test client touches at import — which, with warnings now treated as errors, turned an unrelated upstream release into a red build that passed on a developer machine and failed on all three CI runners the same afternoon.

## [0.15.0] - 2026-09-04

### Fixed

- Export Animation no longer turns down a single frame in silence. A lone frame cannot be animated and the export declined it correctly, but the explanation went to `setStatus` without a tone — and only a toned status is also raised as a toast, so the message landed in the footer pill where the next ambient update overwrote it. The File menu entry, the ⌘G shortcut and the playback popover's "Export GIF…" button therefore all looked like they did nothing at all, while a translated sentence saying exactly what was wrong sat unread in all thirteen locales. The menu entry and the toolbar button are now greyed out whenever the open image cannot be animated, carrying that sentence as their tooltip and kept in step with the frame count, the interface language and the File menu opening; the shortcut reaches the dialog directly and cannot be headed off that way, so its guard raises the reason as a warning toast instead. The same untoned refusals in Convert Dataset — no file open, no dataset chosen, an inverted frame range — are toned in the same pass, so a guard that refuses a click is never mute.

- The rest of the File menu says what it can and cannot do. Close File, Save As ▸ Full Image, Save As ▸ Visible Area and Convert Dataset are greyed out when they cannot run, each carrying the reason on hover; the command palette already left these commands out in that state through its `when:` predicates, and the menu simply had no notion of availability. Two of them were worse off than Export Animation above: `exportFullImage` and `exportVisibleArea` returned early without setting any status at all, so ⌘S and ⇧⌘S with nothing open did nothing and said nothing. They now explain themselves through `status.export.no_image`, new in all thirteen locales, and both gate on `state.hasFrame` rather than `state.dataRaw` alone — `hasFrame` is what the rest of the app means by "a frame is on screen", and dataRaw outlives a failed frame load and an HDF5 dataset rescan, so saving off it could write out the previous frame's pixels while the splash was up. Save As ▸ Viewer Window stays available throughout, because it screenshots the page and does that perfectly well with no image open.

- One definition per rule behind the three doors onto the file commands. Whether a command can run was decided in up to three places — the command palette's `when:` predicates, each export controller's own guard, and the File menu greying added above — and the data-export rule was already written out twice, identically, in the palette and its controller. The rules now live once in `frontend/modules/command_availability.js` (`canSaveImage`, `canExportAnimation`, `canExportData`), and the palette, the menu and the controllers all read them from there. Two consequences worth naming: the palette gated the three image saves on `hasFrame` alone, so it now also withholds them for the moment during an HDF5 dataset rescan when a stale frame buffer is all that remains; and Save As ▸ Viewer Window, which the menu left enabled because a screenshot of the splash technically succeeds, is now refused with the other two, which is what the palette always did. Save As itself greys out with its three children instead of opening a submenu of dead entries.

- The command palette can export an animation, and Export Animation reads ⌘G only on macOS. The palette listed the three image saves and the dataset conversion but not the GIF export, and `PLATFORM_SHORTCUTS` had no `export-animation` entry, so the File menu showed the hardcoded mac label to everyone while the shortcut itself has always accepted Ctrl+G. `command.label.export_animation` is new in all thirteen locales.

- The two Export CSV buttons no longer sit there doing nothing. The peak list's button was the worst case in the interface: `if (!analysisState.peaks.length) return;` and not a word to anyone — click it with no peaks found and nothing whatsoever happened, no toast, not even a footer pill. The ROI button was subtler about it, refusing through an untoned status while its *success* raised a toast, so it shouted when it worked and whispered when it would not. Both are now greyed out whenever there is nothing to write, carrying the reason on hover, and both refuse a click that lands before the repaint with the same sentence as a warning. The reasons are the panel's own empty-state strings, so nothing new had to be translated.

- Every disabled button in ALBIS looked exactly like an enabled one. `.btn` had no `:disabled` rule at all: the same gradient, the same `cursor: pointer`, and a hover state that still lit up. All the careful `disabled = !ready` logic behind Start Export, Export GIF, Start, Cancel and both CSV exports was therefore invisible — the buttons were inert but looked live, which is the same lie a silent failure tells, only earlier. `.btn:disabled` now dims to the treatment the menu items and `.tool-btn` already had, and the four `:hover` variants stop lighting up what cannot be clicked.

- Series operations say why they will not start. Five validations behind the Start button — an unusable step, an inverted frame range, a zero or non-numeric scalar, a missing or non-TIFF normalization image — reported through the footer pill only, so clicking Start with a bad range read as the button being broken. They now raise the reason, matching the outcomes of a run that did start, which already toned. The readiness rule the palette and the controller each spelled out separately is now `canStartSeriesOperation` alongside the others.

- Twelve failures that reported at ambient volume now match their severity. A viewer-window export that could not load its renderer or threw while rendering, a geometry or normalization file picker that crashed, a file picker the platform does not offer, Select pressed with nothing selected, full screen refused by the browser, and a geometry path applied with no file open all put their message in the footer pill, where the next ambient update overwrote it. Real failures tone as errors, refusals as warnings. Four cases are deliberately left ambient: the two background job-status polls, whose terminal outcome already tones, and "no image datasets" / "no image files", which already restore the splash with their own splash status *and* mark the data-source section as a warning — two prominent surfaces before a toast would be a third.

- The greyed-out controls can be asked why. Marking a control unavailable with the native `disabled` attribute puts the explanation out of reach: a disabled element receives no pointer events, so neither the reason on hover nor the guard that would turn a click down out loud can fire — it just sits there dead, which is the dead end the greying was meant to replace. On the ROI export the reason was buried twice over, because the help tooltip reads `data-help` ahead of `title` and then strips `title` from everything it maps. Controls whose unavailability carries an explanation are now marked the way the File menu already marked its entries — `is-disabled` plus `aria-disabled`, with the reason in `data-help-reason`, which the tooltip reads first and the managed hints cannot overwrite. They stay hoverable and clickable: hovering says why, and clicking reaches the guard that says the same thing out loud. The native attribute stays for controls that are simply inert with nothing to say. The mask and saturation checkboxes had the same problem and keep their native `disabled` — a checkbox that looks unavailable but still toggles is worse — so their hint moved to the label around them, where it can be read at all; on the checkbox it never appeared.

- The frame slider and the frame number box have names. Every control beside them carries one — "Previous frame", "Next frame", "Play" — but the two that actually move through a stack were announced as a bare "slider" and "spin button", with no indication of what they select. They sit in a toolbar with no room for a visible label, so the name has to be on the control: `toolbar.frame.slider` and `toolbar.frame.number`, new in all thirteen locales and built from each one's own frame vocabulary. The slider's name is just "Frame", because the role already announces that it is a slider. A hover hint was there all along, which is why this was invisible unless you could not see the screen.

- The contextual hints are now announced, not only drawn. The tooltip carried `role="tooltip"` but nothing ever pointed at it, so all fifty-odd hints were shown to sighted users and to nobody else. The focused control now names the tooltip through `aria-describedby` while it is open, and drops it again on the way out, since a description aimed at a hidden element describes nothing — and any description a control already carried is put back rather than overwritten. Keyboard focus already opened the tooltip, which is what makes this reachable at all.

### Changed

- Dependencies: tifffile 2026.8.23 and, on the development side, eslint 10.9.1. Neither changes behaviour; tifffile is the reader that caught the TIFF tag offsets in 0.14.0, and its patch release is taken here with the DECTRIS tag round-trip re-checked against it.

- The licence notice keeps itself honest. `THIRD_PARTY_LICENSES.md` states the version and licence of every redistributed dependency, and only the version was ever checked. The version column is now copied from `backend/requirements.txt` by `scripts/sync_licence_table.py` instead of typed, and the licence column is checked against each installed distribution's own metadata, which also refuses GPL/AGPL — the release checklist's copyleft review, asked on every test run rather than once per release from memory.

## [0.14.0] - 2026-09-01

### Fixed

- Exported TIFFs state the DECTRIS metadata where a reader will find it. An IFD embedded in a TIFF tag carries file-absolute value offsets, the same convention EXIF uses. ALBIS wrote them relative to the start of the tag payload and read them back the same way, so writer and reader agreed with each other and with nothing else: every value too large to sit inline in a tag entry — the series unique id, the timestamp, exposure time, incident energy, wavelength, beam centre, detector distance — decoded to whatever bytes happened to lie at that offset from the start of the file. Only the small inline values, the series and image numbers and the threshold id, ever came out right. That was true of every TIFF ALBIS has exported, for every tool except ALBIS, and nothing caught it because the only reader in the test suite was our own — a test that parsed the file the way the writer packed it agreed with the writer. tifffile 2026.x decodes this tag natively and is simply the first outside reader to look. The payload cannot know its own file position, since tifffile chooses that when it writes the tag, so it is still packed with offsets from the payload start and rebased once the file is on disk, seeking to the tag rather than reading the frame back. Reading now works from the file bytes and tells the two layouts apart by where their pointers land, so TIFFs already exported with the old offsets keep reading. `tests/test_dectris_tiff_tag_layout.py` checks the written file with a reader built from the TIFF spec rather than from `backend.image_formats`, because that is the only kind of reader that could ever have failed.

### Changed

- Dependencies: uvicorn 0.52.4, numpy 2.5.2, pyzmq 27.2.0, fabio 2026.6.0, tifffile 2026.8.16, and the `eslint` 10.9.0 / `vitest` 4.1.11 dev tooling. Only tifffile is worth a reader's attention: 2026.x decodes the DECTRIS TIFF tag itself, which is how the offset bug above came to light, and it could not be taken until that was fixed. It needs Python 3.12 or newer, which is below the 3.13 floor `pyproject.toml` already declares, so it changes nothing for a source checkout and nothing at all for the desktop artifacts, which bundle their own interpreter.

## [0.13.0] - 2026-08-22

### Fixed

- ALBIS can open a file the detector is still writing. A filewriter holds its output open in SWMR mode for the length of a series, and HDF5 refuses a plain read-only open of such a file — it reports `file is already open for write`, the same bare `OSError` it uses for a corrupt file. ALBIS translated that into "not a readable HDF5 file (it may be incomplete or corrupt)", so the live-acquisition workflow the viewer exists for did not work at all: every frame, dataset listing and metadata read on a running series was refused, and the message blamed the file. The read-only open now retries with `swmr=True`, which sees the frames flushed so far, and because each request opens its own handle the next one sees the frames written since — so the frame count grows with the acquisition. Plain open first, so a finished file costs exactly what it did before, and when both attempts fail the *plain* error is the one reported, because for a genuinely truncated file it is the one that names the real problem. External and linked targets (filewriter2 master/data layouts) go through the same path. `tests/test_hdf5_live_writer.py` stages a real writer process, because HDF5 lets a process reopen a file *it* holds open — an in-process writer would have proved nothing.

- The JUNGFRAUJOCH preview never showed a frame. `cbor2` documents its tag hook as taking `(decoder, tag)`, and the C implementation shipped in the pinned 6.1.x calls it as `(tag, immutable)` — so ALBIS read the tag out of the wrong argument and raised on every message. Nothing surfaced: the worker caught it, recorded `CBOR decode failed: error decoding semantic tag 40`, and went back to waiting, so a feature named in the README simply produced nothing. The hook now finds the tag among its arguments whichever order they arrive in, and the multidimensional-array decoder accepts a tuple payload, which is what `cbor2` actually hands over for the contents of a tag. The existing tests could not see any of this because they called the hook directly, the way the code expected to be called; the new ones go through `cbor2.loads`, which is the only caller that matters.

- A `NaN` in a detector metadata field no longer breaks the geometry panel. An uninitialised NeXus field reads as `NaN`, and `coerce_scalar` passed it on: it survived the unit conversion, reached the analysis payload, and was serialized as the literal `NaN`, which is not valid JSON — so one unwritten field in a file turned the whole response into a parse error in the browser. Non-finite values are now reported as absent, which is both true and a case the interface already handles.

- `POST /api/analysis/series-sum/start` rejects a `step` of `0` instead of silently summing in chunks of ten. The value was read as `payload.step or 10` while the request model already defaults it to `10`, so the fallback never handled a missing value — it only rewrote an explicit `0`, which made the `step must be >= 1` rule below it unreachable for the one value a user is most likely to send by mistake.

- The settings dialog's four tab panels carried `role="tabpage"`, which is not an ARIA role. A role that does not exist is worse than none: it replaces what the element would have been announced as with nothing, so assistive technology saw a tablist whose tabs pointed at nothing — in the one dialog where the rest of the accessibility work was careful. They are `tabpanel` now, and the tabs and panels are actually associated (`id`, `aria-controls`, `aria-labelledby`), because a valid role on an unassociated panel is still broken. A test rejects any invented role in the shipped HTML.

- The `Host` header check now applies where the attack it exists to stop actually applies. A wildcard bind switched the check off entirely, on the reasoning that a LAN or container client arrives under a name that cannot be predicted. The effect was that the defence was present on a loopback bind, where DNS rebinding cannot reach anything, and absent on `0.0.0.0` — which is the Docker default and the documented way to expose ALBIS on a network. Any page in the user's browser could point its own domain at that address and read `/api/browse`, `/api/files` and `/api/frame`; the cross-site check only covered writes. What is predictable is narrower than a name: rebinding needs one, because the browser copies the name from the URL into `Host` and only DNS can be made to point it elsewhere. An address cannot be rebound, and a cross-origin response fetched from one is still unreadable to the page that asked for it. A wildcard bind therefore answers to any IP literal and to this machine's own hostnames, and refuses a foreign name. Deployments reached under a name ALBIS cannot derive — a reverse proxy, a container service alias — set `server.allowed_hosts`, which the `403` names, and `["*"]` still turns the check off. A non-loopback bind logs one line at startup saying what it will answer to, so the operator who typed `0.0.0.0` learns this at startup rather than from a colleague's `403`.

- Directory scans are bounded, and say when they were cut short. The file list, the folder list and the newest-matching-file search walked with no limit of any kind: unlimited depth by default, no cap on entries, no time budget. Autoload turned that into a poll — about once a second, uncached, for as long as a folder was watched — so on a beamline data directory ALBIS spent every second walking a filesystem it could not finish, holding a threadpool worker each time, and answered with a partial listing that looked complete. Walks now carry a budget (`data.max_scan_entries`, default 200000; `data.max_scan_seconds`, default 5.0) and report `truncated` when they hit it: as a field on `/api/files`, `/api/folders` and `/api/autoload/latest`, and as `X-Scan-Truncated` on the latter — including on its bodyless `204`, where "no newest file because the walk ran out" would otherwise be indistinguishable from "this folder is empty". The interface says the folder is too large to scan rather than that it is empty. The autoload poll is cached under the existing `scan_cache_sec`, and the cache now single-flights its loader, so concurrent pollers share one walk instead of starting their own. `data.max_scan_depth` stays unlimited by default on purpose: a depth limit hides files that sit deeper, silently and forever, while a budget stops at "enough for now" and says so.

- Exported TIFF and CBF files say that ALBIS made them. An export is not a copy of the detector's output — the dtype is widened, masked gaps become `-1`, bad and saturated pixels become `-2` — while the written mini-CBF header declared `SLS_1.0` and listed detector, wavelength, distance and beam centre with no mention of ALBIS, the source file, the frame, or the substitutions. XDS or DIALS read that as genuine detector output carrying values ALBIS chose. Both writers now add provenance: the build that produced the file, the source name with dataset, frame and threshold, and the convention in effect. TIFFs carry it in the standard `Software` and `ImageDescription` tags. Files written without source metadata — a summed series, for instance — still name the build, because those are derived data too. A source's own header text is preserved and appended to, not replaced. Pixels are untouched by any of this, and a test asserts that.

- The Docker image installs the dependency set that is pinned. It carved `hdf5plugin` out of `backend/requirements.txt` and installed `4.1.3` instead of the pinned `7.0.0`, because `4.1.3` has no `aarch64` wheel and had to be built from source — which is what the surrounding `--no-build-isolation --no-deps` step and its extra build dependencies were for. Two consequences: the published image had different HDF5 filter support from every desktop build, so a dataset that opened on a workstation could fail in the container; and `THIRD_PARTY_LICENSES.md` described a version the image did not contain, which the release checklist explicitly requires it not to do. `7.0.0` ships manylinux wheels for both published architectures, so the carve-out is gone and the install is the plain pinned set. The compiler toolchain stays, because `dectris-compression` publishes no wheels at all. `tests/test_shipped_dependency_parity.py` now fails when the Dockerfile names a version the requirements do not, when a requirement is filtered out of the install, or when the licence table and the pins disagree.

### Added

- Configuration can come from the environment and the command line, not only from a JSON file. For the published container images that was real friction: the conventional `docker run -e ALBIS_DATA_ROOT=/data` did nothing, so changing one value meant baking or mounting a file. Every config key now has a matching `ALBIS_<SECTION>_<KEY>` variable, derived from the key so the two cannot drift; `ALBIS_CONFIG` names the file outright and then *replaces* the search rather than joining it, because quietly reading a different file than the one you named is the worst possible outcome. The launcher accepts `--host`, `--port`, `--allowed-hosts`, `--data-root`, `--log-level`, `--language`, `--no-browser`, `--config` and `--version`, each of which sets the environment variable for the same key — one precedence order to explain and one to test. Arguments ALBIS does not recognise are logged and ignored: a desktop build is started by the operating system, which passes things nobody typed (macOS sends `-psn_0_...`, and a document path when ALBIS is used to open a file), and refusing to start over one of those would be a worse failure than ignoring it.

  A key the environment decides cannot be changed by saving the config file, so **Settings** disables those fields and names them, rather than accepting an edit the next start would ignore. `GET /api/settings` reports them as `env_overrides`, and both the launcher and the backend name them in the log at startup — a value from the environment is invisible in the file, so "the file says 127.0.0.1" and "ALBIS is listening on 0.0.0.0" can both be true and only the log explains it.

- **File → Open Recent**: the last ten files opened, newest first, surviving a browser restart. The interface remembered panel widths, section states, autoload settings and SIMPLON hosts, but not which data anyone had looked at, so reopening yesterday's dataset meant walking the file browser back to it every morning. Only explicit opens are recorded — a watched folder loading a new file every second would otherwise fill the list with frames nobody chose — and an entry that can no longer be opened says so and removes itself rather than failing again tomorrow.

- [Compatibility Policy](docs/COMPATIBILITY.md): what a version number promises. `SECURITY.md` said configuration keys and API details may still change *because* ALBIS is `0.x`, which means `1.0.0` withdraws that sentence and replaces it with a commitment — and no document said what the commitment covers. Meanwhile `API_CONTRACTS.md` called the HTTP surface "the stable contract" while two endpoint families are versioned and the rest are not, leaving a reader unable to tell which was the promise. The policy names the covered surfaces (endpoints, parameters, response fields, status codes, binary headers, classification vocabularies, configuration keys, exported file layouts, shortcuts), names what is deliberately not covered (log format, internal module layout, the frontend's own calls, performance characteristics, translations), and states the deprecation path: announced with its replacement, warned for at least one minor release, removed only in a major one. It is published now, while it can still be argued with.

- The Docker CI job decodes a frame. It checked `/api/health` and a file listing, neither of which touches the HDF5 filter plugins — those libraries are only loaded when chunks are actually pulled in, which is why `scripts/make_compressed_hdf5_fixture.py` and the packaged desktop smoke test exist. The one artifact whose dependency install differed from a plain `pip install` was the one artifact never asked to decode anything. It now reads a frame from the compression-filtered fixture and checks the payload length against `X-Dtype`/`X-Shape` and the pixel values against what the generator wrote, so a filter that silently produced zeros fails the run.

### Changed

- The frame slider follows a series that is still being written. The SWMR fix made a live file *readable* and `/api/metadata` reports the current frame count on every request — but the interface asked once, at open, so a viewer opened during a run showed the count the acquisition happened to have at that moment and the frames written since were unreachable without closing and reopening the file. Half a fix is easy to mistake for a whole one.

  `/api/metadata` now also reports `writer_present`, which comes free: needing SWMR to open the file at all *is* the signal that someone still holds it. While that flag is set the interface re-reads the count about once a second and grows the slider; when the filewriter closes the file the flag drops and the polling stops by itself, so a finished file costs nothing. The re-read deliberately touches the count and nothing else — not the frame on screen, not the playback position, not the mask — because `loadMetadata` resets all three, and on a one-second timer that would drag the viewer back to the first frame for as long as the run lasted. Verified against a real writer process through a real server: 2 → 4 → 5 → 6 frames while the run was live, then settled when it ended.

- `GET /api/browse` is bounded like the other scans. The recursive walks were budgeted first because they looked like the risk, but this is the endpoint the file browser panel actually calls, and it had no cap at all — while a beamline folder is frequently flat and enormous, one directory per run holding a hundred thousand frames. Unbounded that meant a `stat` per entry, a dict per entry, a sort across all of them and the whole listing serialized, for something nobody could read. It now shares one entry budget across its folder and file passes and reports `truncated`.

  Writing the test for it found a bug in the budget itself: "0 means unlimited" was stored as the same value an exhausted counter reaches, so once the allowance ran out every remaining entry was let through — silently, and only in the second pass. Unlimited is now held separately from the count.

- ALBIS is built on **Python 3.13**, not 3.10. 3.10's upstream support ends in October 2026, and the desktop artifacts bundle the interpreter — every `.dmg`, `.exe` and `.AppImage` ships a CPython inside it — so releasing `1.0` on 3.10 would have meant shipping an interpreter that stops receiving security fixes weeks later. The timing is also a compatibility question: `docs/COMPATIBILITY.md` puts the Python a source checkout needs inside the covered surface, so raising that floor after `1.0` would be a major-release change. Now it costs a changelog entry.

  3.13 rather than 3.12 or 3.14 because it needs **no dependency changes at all**: every pinned requirement already has 3.13 wheels at the exact version ALBIS ships, and the one sdist-only dependency (`dectris-compression`, a C extension) builds cleanly. 3.12 would have bought a year less for identical work. 3.14 is blocked only by the pinned `numpy`, whose 3.14 wheels start at 2.3 — hence the `<3.14` upper bound in `requires-python`, which says exactly what is tested and comes off when numpy is bumped.

  Nothing changes for anyone using a packaged build: the interpreter is inside the bundle, and there is nothing to install. Running from source now needs 3.13, which the Power User Guide and the Developer Guide both say.

  Verified rather than assumed: the pinned dependency set installs unmodified on 3.13, the full suite passes on it, and a real PyInstaller build of the app passes the same packaged-binary smoke test CI runs — the one that decodes a compression-filtered HDF5 frame and checks that zstd came along.

- A test now compares every statement of the supported Python version against `.python-version`: `pyproject.toml`, the ruff and black targets, all four workflows, and the Docker base image. The image is checked twice, because the version appears in the tag *and* inside `HDF5_PLUGIN_PATH` — and the second one fails silently. A stale plugin path builds, starts, and answers `/api/health` while quietly losing every HDF5 compression filter, so real detector data stops decoding with nothing to show for it. The container frame-decode smoke test added earlier is the other half of that guard.

- The coverage gate is `77`, not `50`. Actual coverage was 76%, so 26 points of real coverage could be lost without CI noticing; the new tests took it to 79% and the gate now sits just under that, with enough margin for the platform-specific branches in `os_actions`. The lift came from the places that only fail in front of a detector or a beamline filesystem: the series-summing request gate (57% → 93%), the unit conversions all detector geometry is read through (63% → 99%), and the JUNGFRAUJOCH message handling (58% → 83%) — where writing the tests is what found the decode bug above.

- The development tooling is pinned, and the commit hooks now run what CI runs. `pytest`, `pytest-cov`, `httpx`, `ruff` and `pre-commit` floated to whatever was newest, so an unrelated upstream release could turn a commit that changed nothing into a red build — a real prospect for `ruff`, which adds rules. Worse, `.pre-commit-config.yaml` pinned ruff `v0.9.7` while CI installed the latest (`0.16.4` today): seven minor versions apart, checking different rules, so the hook and the gate disagreed by construction.

  The hooks also ran `ruff-format` while CI gates on `black` — two formatters, and not compatible ones: `ruff format` wanted to rewrite three files that `black` considers correctly formatted. Anyone who had installed the hooks was having commits reformatted into a state CI would then reject. `ruff-format` is gone, black owns formatting, and `ruff` lints. Tests now fail when a dev requirement loses its pin, when a hook version stops matching the pinned one, or when a second formatter reappears.

- `ruff` now also checks `albis_launcher.py`. It was outside the lint scope in every workflow, which is how a file with argument parsing, socket handling and platform branches had no linting at all.

- Two configuration keys added for the scan budget: `data.max_scan_entries` and `data.max_scan_seconds`, both documented in the Settings Reference and both in the published schema.

- `backend/services/root_scan_cache.py` becomes `backend/services/scan_cache.py`, keyed by scan rather than by "root files" and "root folders", so the autoload poll can share it. The directory walks move out of `backend/app.py` into `backend/services/directory_scan.py`, where the budget and the truncation reporting are unit-testable without starting the app.

- A cached listing is dropped after an upload. The upload flow asks for the file list to find the file it just wrote, and a root scan taken a moment earlier did not contain it.

### Documentation

- The configuration file ALBIS writes on a first packaged run failed validation against the schema ALBIS ships for validating it: `launcher.startup_health_timeout_sec` was in `DEFAULT_CONFIG`, in no schema and in no document, and `additionalProperties` is `false`. The schema also documented a `startup_timeout_sec` default of `5.0` that the code has never used — it is `10.0`, as were the example config and the guide wrong about it. The check that fails when a `ui` key is undocumented now covers every section, and a second one compares the schema's keys and defaults against the code, so this class of drift cannot ship again.


## [0.12.0] - 2026-08-21

### Added

- ALBIS knows which build it is. The commit was already resolved at packaging time to name artifacts like `ALBIS-linux-x64-v0.12.0-a1b2c3d.tar.gz`, then discarded, so the running program could not say which build it was and neither could a bug report: two builds of one release are indistinguishable by version number. `scripts/stamp_build.py` writes it before packaging, the Docker image takes it as a build argument, a checkout falls back to `git`, and `/api/health` reports it. An unstamped build reports no commit and shows its version alone rather than inventing one.

- The footer reports whether the release is current, instead of the answer existing only inside a dialog that opened once at startup and was then gone. The row becomes a control only when an update is actually pending, in which case it opens the existing update dialog rather than duplicating its release link.

- **Copy build info** puts the version, commit, server state and browser into the clipboard for pasting into an issue. It falls back to a selection-based copy where the Clipboard API is unavailable — that is a plain-HTTP LAN session, which is a documented way to run ALBIS and therefore the ordinary case for a remote user rather than an edge case.

- ALBIS now notices when a tab has fallen behind the server. The caching policy already rules out being *served* a stale frontend: entry documents are `no-store` and modules revalidate against an ETag. What it cannot rule out is a viewer left open across an upgrade — the code in memory then predates the server it is talking to, and only a reload fixes it. The footer says so and offers the reload. Because the check compares version *and* commit, it also catches a rebuild of the same release, which a version comparison misses.

- A test that `VERSION`, `package.json`, `pyproject.toml` and `CITATION.cff` all agree on the version. Nothing compared them before: the release workflow checked the git tag against `VERSION` and a human was asked to eyeball the rest, so two of the four could drift a release apart without any check failing. A second test fails when a `ui` configuration key has no entry in the Power User Guide's Settings Reference.

### Changed

- The **Versions** footer names the build rather than repeating itself. It showed two rows, `Frontend: local` and `Backend: v0.11.0`. The first was a string literal in `app.js` that no build step ever replaced, so it read `local` in every shipped artifact on every platform; the second repeated what **Help → About** already said. Since the frontend and backend ship inside one bundle they cannot disagree on a version, so the popover asked a question that had no answer and answered one nobody asked. It now shows one line — `ALBIS v0.12.0 · a1b2c3d` — naming the commit the build came from.

- The security policy no longer disclaims the version that is actually shipping. It promised triage for `1.x` releases and best-effort for `0.x`, while every user was on `0.x` — so read literally, no released version was supported. Support is now stated against the latest published release regardless of its number, with the `0.x` caveat limited to what semantic versioning actually implies about configuration and API stability. The scope section also says outright that an unauthenticated listener exposed to the internet is a deployment choice rather than a vulnerability.

- The Python packaging metadata called ALBIS `Development Status :: 5 - Production/Stable` while the version was `0.11.0`; it now says `4 - Beta`, matching the version and the security policy.

### Documentation

- ALBIS now states what it sends over a network (`docs/NETWORK_AND_PRIVACY.md`), because it was not saying so anywhere a user or a facility's IT group would look. There is no telemetry and never was — but the interface asks GitHub for the latest release at every startup, and the only trace of that in any document was one line of comment in the example configuration. The new document names the exact URL, what the request contains (the running version, in the `User-Agent`, and nothing else), how often it happens, what happens when it fails, and how to switch it off. It also says plainly where image data, paths and logs stay, and separates the traffic ALBIS starts by itself from the SIMPLON and JUNGFRAUJOCH addresses the user typed. Summarised in the README, the User Guide, and the built-in help (F1).

- The Settings Reference documented six of the eight `ui` configuration keys. The two missing were `language` and `auto_check_updates` — the second being the off switch for the only outbound request ALBIS makes, which meant the setting existed, shipped enabled, and was undocumented. A test now fails when a `ui` key has no entry.

- ALBIS can be cited. `CITATION.cff` gives GitHub a **Cite this repository** button with APA and BibTeX, which for software used to produce published results is the difference between being credited and being a footnote nobody can resolve. The release checklist gained the one-time Zenodo setup for a permanent DOI, and the file's version is now covered by the release version check.

- Troubleshooting covers the two things the footer now surfaces: what the reload prompt means, and that the **Versions** button copies the exact build to quote in a report.

## [0.11.0] - 2026-08-21

### Documentation

- There is a **User Guide** (`docs/USER_GUIDE.md`), organised by task rather than by where the buttons are: opening data, moving through a series, making the image readable, measuring a region, resolution rings and reflections, following a running experiment, combining a series, exporting, comparing two views, and working from another machine. Until now the documentation went from an install page straight to a configuration and API reference, with nothing covering the work itself. Linked from the README and the built-in help.

- MYTHEN(2) acquisitions are documented. Support has shipped for some time — a dedicated reader, its own error handling, its own tests — but no document a user reads mentioned it, so nobody with a strip detector could discover it. The README, the format list and the in-app help now cover opening an acquisition through its `.cfg`.

- The built-in help (F1) lists the keyboard shortcuts. The app advertises twelve in its own menus and the help described two, so the command palette, dataset conversion and animation export were reachable only by chance.

- The built-in help stopped describing a dialog that no longer exists: it named settings groups from before Settings was regrouped into tabs, and pointed at the README for API details that live in the Power User Guide. Both are corrected, and the guide is now linked from the help.

- Troubleshooting covers what actually goes wrong: a file that will not open yet, the `403` you get behind a reverse proxy before setting an allowed host, settings that appear to have reset because the config could not be read, and the first-launch warning on Windows.

- The README no longer implies 1.0 has shipped, and its highlights list mentions exports, remote performance and the thirteen-language interface.


### Security

- ALBIS no longer answers requests a web page made on the user's behalf. It has no authentication, on the reasoning that the only person who can reach a local viewer is the person in front of it — but while ALBIS runs, every page the user visits can send requests to it that arrive carrying the user's own local access. Two of those got through. A page whose own domain resolves to `127.0.0.1` was same-origin with ALBIS as far as the browser was concerned, which made the API readable, `/api/browse` included. And `POST /api/upload` uses a form encoding that predates CORS and is sent with no preflight, so any page could write a file into the data directory and simply not read the reply. ALBIS now checks the `Host` header, and refuses state-changing requests — plus the two endpoints that open a native file dialog — when the browser reports them as coming from another site.

  Nothing changes for normal use. A local browser, a `0.0.0.0` bind, and clients that are not browsers are all unaffected; the last of those is deliberate, since the Remote Stream API exists to be called by detector-side scripts and a non-browser client can set any header it likes. **One case needs configuration:** a reverse proxy in front of a loopback bind forwards its own hostname, so add it to the new `server.allowed_hosts` (see *Reverse Proxies and Remote Access* in the Power User Guide). A refused request is logged and answers `403` naming the setting.

### Changed

- Settings covers the whole configuration again. **Allowed hosts**, **Response compression** and **Health check timeout** had no control, so the two settings a reverse-proxy deployment needs could only be reached by hand-editing `albis.config.json` — and getting `allowed_hosts` wrong there means every request is refused. Allowed hosts accepts a comma-separated list and applies as soon as it is saved.

- Settings is grouped into **Viewer**, **Connection**, **Data** and **Logging** tabs instead of four stacked sections. Twenty-three controls competed for attention on one scrolling page; six to eight are now on screen at a time and the dialog no longer scrolls. The tabs are the same control the viewer panel uses.

- Settings says which fields need a restart, and only once one has changed. Instead of a marker on ten of the twenty-four controls — enough repetition that it read as decoration — the footer names what you actually edited: *Restart to apply: Port, Response compression*. A value with a special meaning is explained under its field rather than inside its label, which had made twelve of sixteen labels wrap.

- **Save** now closes the settings dialog, and **Save & Close** is gone. Two buttons for the same intent made you choose between them for no benefit.

- The external-connections checkbox keeps its label when ticked. It used to be replaced by the warning text, which left the control no longer describing what it does — and no label at all for switching it back — while repeating the warning already shown beneath it.

- Stepping through frames is markedly faster on large detectors. Every frame recomputed whole-image statistics, and the median was found by copying every pixel into a fresh array and selecting through it twice — on a 4M detector that was 150 ms and 114 MB of garbage per frame, on a 16M detector 560 ms and 431 MB, and it ran on every arrow-key press, not just during playback. Detector data is integer, so the median now comes from a counting pass over reused buffers, exact as before; the two per-pixel objects the loop allocated are gone; and auto-contrast no longer makes a scan for a saturation value the caller already knows, nor takes a logarithm per pixel to find extremes it can get by transforming the two endpoints. Measured on frames with overflow pixels and the mask on, whole-image statistics drop from 150 ms to 47 ms on a 4M detector and 560 ms to 181 ms on a 16M one, with the total per-frame cost roughly halved. Every value is unchanged.

- Docker images no longer allow absolute paths. The desktop default stays `true` — on a workstation, whoever browses to an absolute path already owns the machine — but the image listens on `0.0.0.0` with no authentication, where that reasoning does not hold and anything reaching the port could otherwise read the whole container filesystem. The documented setup is unaffected, since it already mounts data at `/app/data`, which is `data.root`; several mounts side by side there work fine. Set `data.allow_abs_paths` back to `true` in a mounted config if you deliberately want paths outside it.

### Fixed

- A mask can no longer end up attached to the wrong file. Switching files while the pixel mask was still loading let the previous file's mask land on the new one, and because masks from the same detector have the same shape, nothing detected it: the frame rendered and its statistics were computed against a mask belonging to another dataset. It did not correct itself either — the mask was recorded under the new file's name, so it was treated as already loaded for the rest of the session.

- An HDF5 file whose data cannot be decompressed now says so instead of failing as a server error. Opening a file and reading from it are separate steps: detector data needs a compression filter that HDF5 loads only when the pixels are actually pulled in, so a missing filter surfaced past the check added for unreadable files.

- A config ALBIS cannot read no longer stops it from starting. Configuration is loaded before anything else, including logging, so a file it could not parse ended the process before there was any way to report it — from a double-clicked desktop build, nothing appeared to happen at all. Two ordinary situations reach this: a config truncated by a crash while settings were being saved, and one written by a newer ALBIS whose keys an older build rejects, which is what a downgrade looks like. ALBIS now starts on defaults instead, says so in the log, and leaves the file untouched in case it can be repaired by hand; saving settings replaces it.
- Saving settings can no longer leave a damaged config behind. The file was rewritten in place, so an interruption mid-write truncated it — the very thing that used to stop the next start. It is now written alongside and renamed into place, so the config on disk is always either the old contents or the new ones.

- Big-endian detector data no longer fails to load. Any frame whose bytes are stored most-significant-first — an HDF5 stack written that way, a raw frame pushed to the Remote Stream API with a `>u2`-style dtype, or a JUNGFRAUJOCH preview image, whose CBOR typed-array tags are big-endian by definition — returned a server error instead of an image. The byte-order swap they all pass through used a NumPy call that NumPy 2.0 removed, so it failed for exactly the data that needed swapping and for no other. The three copies of that swap are now one shared helper, which is what let two of them drift onto the removed call while the third was fixed.
- A file that cannot be decoded is now reported as such instead of as an ALBIS failure. Opening a truncated or corrupt HDF5, TIFF, CBF, or EDF — most often a file the filewriter has not finished writing — surfaced a bare "Internal Server Error". It now names the file and the reason, so it reads as something to retry rather than something broken.
- A truncated EDF is no longer displayed as if it were complete. fabio zero-fills the part of the frame it could not read and reports the shortfall only in a log line, so the missing region rendered as genuine zero counts, with nothing to distinguish it from real data.
- Live metadata from an external producer can no longer break the frame it describes. Text supplied by a remote stream or a JUNGFRAUJOCH series — a display name, a sample name, a timestamp — is sent back in response headers, and three kinds of value broke that response for as long as the frame stayed current: a character outside Latin-1 (a 500), a line break (the connection dropped mid-response), and a very long value (past what the client will read). Such text is now percent-encoded on the way out and decoded for display, so a non-ASCII sample name survives intact rather than being dropped or mangled.

## [0.10.9] - 2026-08-20

### Added

- Recently viewed frames are kept in memory, so stepping back to a frame — or replaying a stretch you have already watched — costs no transfer and renders immediately. The budget is memory rather than a frame count, since a frame ranges from about 4 MB on an EIGER 1M to about 18 MB on a 4M detector; tune it in **Settings -> Viewer** or with `ui.frame_cache_mb` (default 256 MB, `0` disables it). Frames are never cached while autoload is running or a watch is armed, because the file may still be growing under the filewriter.
- Data source: the SIMPLON address field remembers detector addresses that answered — a successful connection test or a started monitor — and offers them back as autocomplete. Only addresses that worked are stored, so a failed typo is never suggested.
- Data source: **Test** button for the JUNGFRAUJOCH preview endpoint, reporting whether the port accepts connections and naming the cause when it does not (unknown host, refused port, timeout). It is a reachability check: frames are confirmed once the preview starts.
- Backend `GET /api/jfjoch/probe`: TCP reachability check for a preview endpoint.
- `GET /api/health` now reports `compression_encodings`, the response encodings the running build can produce. zstd needs a native extension that a packaged build could fail to bundle, in which case remote sessions would quietly fall back to gzip; this makes that visible rather than silent.

### Fixed

- Settings: opening the settings dialog and saving no longer discards configuration that has no field in it. Every section was rebuilt from the dialog's controls alone, so hand-edited keys without a control — `server.compression` and `ui.frame_cache_mb` — were dropped on save and silently reset to their defaults.
- Playback no longer freezes at higher frame rates. When a frame took longer to load than the gap between ticks, each tick aborted the load the previous one had started, so nothing was ever displayed until playback was stopped — and the faster the selected rate, the more certain the stall. Playback now waits for the frame in flight instead of cancelling it, so the selected rate acts as a ceiling and a slow source simply plays more slowly. Changing speed mid-playback now takes effect without restarting it.
- Data source: the SIMPLON **API Version** field is no longer a guessing game. When the configured version is absent but a known one answers, the connection test adopts the working version, applies it to the field and says so.
- Data source: the JUNGFRAUJOCH preview endpoint accepts a bare `host:port` and fills in `tcp://`, repairing mistyped separators. A missing port is now rejected up front with wording that says what to enter, instead of failing later inside ZeroMQ. Path transports such as `ipc:///tmp/x` are left untouched.

### Changed

- Remote sessions transfer far less data. Frames travel as raw pixel bytes, so a single EIGER 1M frame is 4.4 MB on the wire and a 4M frame is around 18 MB — the reason the UI felt sluggish when the browser was not on the same machine as the server. Responses to remote clients are now compressed, using zstd where the browser supports it and gzip otherwise: measured on real EIGER data, a frame drops to 1.9 MB and the frontend's cold load drops from 1134 KB to 323 KB. Nothing changes for local use — a browser on the same machine is never compressed, since the transfer was already instant, and a browser that does not support zstd is never sent it.
- Reloading the UI over a remote link no longer refetches the whole frontend. Modules, styles and locales were previously marked `no-store` and re-downloaded in full on every single load; they are now revalidated instead, so an unchanged file comes back empty. Entry documents are still never stored, so an upgraded backend is never paired with a stale UI.
- New `server.compression` setting: `"auto"` (default, compress for everyone except a local browser), `"on"` (always — use this behind a reverse proxy, where every request otherwise looks local), or `"off"`.
- New dependency: `zstandard` (BSD-3-Clause). It is optional at runtime — without it ALBIS serves gzip instead of failing.
- Dependencies: `starlette` is now pinned explicitly (`1.6.0`). FastAPI only requires `starlette>=0.46.0` with no upper bound, so the version actually installed could drift between machines and CI — and the response-compression code builds on Starlette's compression responder, whose interface changed in 1.6.
- Development: ESLint reports zero warnings after removing two dead symbols, so a new warning is visible immediately.

## [0.10.8] - 2026-08-05

### Added

- Data source: a **Test** button beside the SIMPLON monitor address (Enter in the field works too) reports whether the detector answers. On success it names the detector and serial number, so the address can be confirmed to point at the intended instrument; on failure it names the cause — unknown host, refused port, wrong API version, or timeout.
- Backend `GET /api/simplon/probe`: connection test for a SIMPLON address. A detector that does not answer is a successful diagnosis (`200` with `status: "error"` and a classified `code`), not a transport error; only an unusable address returns `400`.

### Fixed

- Data source: the SIMPLON monitor address now accepts what operators actually type. A bare hostname or IP gains `http://`, a mistyped scheme separator is repaired, and a URL pasted from the SIMPLON docs has its `/monitor/api/<version>` path stripped. The field shows the canonical form it will use, so typing `192.168.1.10` becomes `http://192.168.1.10`. An explicit port is always kept; omitting one means the detector default of 80. Previously a bare IP was rejected outright and the placeholder suggested port 5000, which SIMPLON does not use.
- Data source: a failing SIMPLON poll now says why. The status line reads, for example, `SIMPLON: Connection refused on port 5000 — SIMPLON normally listens on port 80.` instead of `SIMPLON: error`, and the same wording is used by the connection test. Addresses persisted by earlier versions are normalized when settings load, so a saved bare host starts working instead of failing forever.

### Changed

- API: `502` responses from `/api/simplon/monitor`, `/api/simplon/mask` and `/api/simplon/mode` now carry a classified object detail (`{"detail": {"summary", "code", ...}}`) rather than a plain string, so clients can localize the reason. The `url` query parameter accepts a bare hostname. See `docs/API_CONTRACTS.md`.
- Dependencies: fastapi 0.141.1, uvicorn 0.52.1, cbor2 6.1.4, jsdom 30.0.1.
- Development tooling moved to Node 24 (Node 20 reached end of life in April 2026, and jsdom 30 requires Node 22.22 or newer). The supported floor is Node `>=22.22.2`; `npm ci` now fails immediately on an older Node instead of installing an incomplete tree. This affects contributors only — no packaged artifact contains Node.

## [0.10.7] - 2026-08-03

### Fixed

- Linux AppImage: build against the oldest supported glibc (2.35 / Ubuntu 22.04) so it no longer fails on startup with `version 'GLIBC_2.38' not found`. Also stop stripping/UPX-ing the numpy-vendored OpenBLAS library on Linux, which corrupted its segment alignment and broke `import numpy` ("ELF load command address/offset not page-aligned") on glibc 2.35.
- Viewer: hovering a pannable (zoomed) image now shows the normal arrow cursor instead of an open-hand "grab" cursor; the closed-hand still indicates an active drag.
- Launcher: `logging.level` is now honored by uvicorn's own loggers, so setting `CRITICAL` silences the access log (`INFO: ... "GET /..." 200 OK`) instead of printing it regardless.

### Added

- CI: a glibc-floor guard (`scripts/check_glibc_floor.sh`) that fails the Linux build if the packaged bundle requires a glibc newer than 2.35, preventing this class of regression.

## [0.10.6] - 2026-07-03

### Added

- File browser: click a Details-view column header (**Name / Type / Modified / Size**) to sort, click again to flip direction, with a caret indicating order. Adds Size and reverse-Type sorting; the header and the Sort dropdown stay in sync.
- File browser: the Path field is now editable — type or paste a directory and press Enter to jump there (a file path drops you in its folder). A non-existent path shows a clear "Path not found" instead of silently redirecting to Root.
- File browser: press Enter in the search box to jump to the first match (and open it if it is the only match). Folder/file counts now appear in the section headers (e.g. `Image Files (241)`), and a failed load offers a one-click **Retry**.
- Backend `/api/browse`: new `requestedPathMissing` flag plus `type_desc` / `size_asc` / `size_desc` sort modes. New i18n strings localized across all 13 locales.

### Changed

- File browser: larger, responsive window that scales to the screen; the file list expands to the bottom instead of a small fixed height.
- File browser: Details view and **First image only** are now the defaults.
- Selection now survives a re-sort — reloading the same directory restores the highlighted file by path, so the Select button no longer blinks off when reordering.
- Series and sort choices are no longer reset when passing through a folder that cannot use them; the control disables and the choice returns on the next compatible folder.
- Folder-select mode is a true folder picker: the file list and file-only filters step aside so a file can't be picked when a folder is required. The browser focuses the first entry on open for immediate keyboard navigation.

### Notes

- The file-browser polish release: bigger window, click-to-sort columns, editable path, better defaults, and smarter search.
- This release is called: "Browse Like You Mean It."

## [0.10.5] - 2026-07-01

### Added

- File browser: remembers the last directory across sessions and reopens there instead of returning to root; a vanished path safely falls back to root.
- File browser: the **First image only** filter now collapses a DECTRIS HDF5 series (`PREFIX_master.h5` + `PREFIX_data_000001.h5…`) down to the single master file, with a badge counting the hidden data files. Standalone and summed `.h5` files are left in place.

### Changed

- When ALBIS asks you to choose a *folder*, the dialog now shows folders only: the file list, format filter, and series filter step aside, the folders pane goes full-width, and the current folder is pre-selected so **Select** is armed on open. File-open mode is unchanged.
- HDF5 series detection uses a strict `_master.h5` / `_data_NNNNNN.h5` matcher, so ordinary numbered `.h5` files are never grouped by accident; backend and frontend aggregate identically.
- Housekeeping: bumped `hdf5plugin`, several Python deps, and ESLint via Dependabot.

### Notes

- The file browser gains a memory, series-to-master collapsing, and a real folder picker.
- This release is called: "Now Where Was I?"

## [0.10.4] - 2026-07-01

### Added

- Peak Finder: every peak now shows its local signal-to-noise (SNR) in the table — the score the finder already ranked by, previously discarded.
- Peak Finder: with detector geometry set, the list gains a **d (Å)** column showing each reflection's resolution shell; it updates instantly when distance or beam center changes and hides itself when there is no geometry.

### Changed

- Peak Finder: peaks now land on their intensity-weighted centre of mass (sub-pixel centroids) instead of the brightest pixel.
- Peak Finder: local-maxima detection went from 4- to 8-connected, so spots behind a diagonal neighbour are no longer missed and flat plateaus are not double-counted.

### Fixed

- Peak Finder: a footprint check now rejects lone hot pixels and cosmic-ray spikes (zingers) before they reach the list. Still a single linear full-resolution pass — no downsampling, same speed.

### Notes

- The Peak Finder release: cleaner spots, sub-pixel centroids, and SNR + resolution right in the table.
- This release is called: "Spot On."

## [0.10.3] - 2026-06-30

### Added

- Added support for non-square ("strixel") detectors such as DECTRIS POLLUX PANORAMA HR. The per-axis pixel sizes from the master HDF5 (`x_pixel_size` / `y_pixel_size`) are now kept distinct instead of averaged into one scalar, and the image is displayed with the correct physical aspect ratio. The data matrix stays pixelwise — only the display mapping is stretched (`pixelAspect = y_pixel_size / x_pixel_size`).
- Added physical ROI readouts alongside the pixel values: ROI size in mm and area in mm², computed from the per-axis pixel sizes.

### Changed

- Threaded the per-axis display aspect through every screen↔image transform — cursor probe, box/line/circle ROIs, peak markers, resolution rings, the overview thumbnail, cross-window sync, and visible-region export — so all overlays stay aligned on anisotropic detectors. Square detectors are unaffected (aspect = 1, every path identical to before).
- Circular/annulus ROIs are now physical resolution shells: a true circle on screen that coincides with the resolution rings (an ellipse in pixel space). Their radial profile is binned by physical radius and labels the x-axis in millimetres, so the azimuthal integration is correct for elongated pixels.
- Resolution rings and the per-pixel resolution readout now use the true per-axis physical distance.
- Added DECTRIS JUNGFRAU and POLLUX (including rectangular "strixel" pixels) to the README compatibility list.

### Notes

- ALBIS `0.10.3` teaches the viewer that pixels aren't always square — DECTRIS POLLUX's elongated "strixels" now display, measure, and integrate with correct physics.
- This release is called: "Strixel Things."

## [0.10.2] - 2026-06-28

### Added

- Added a secondary resolution axis to the ROI line and radial (circle/annulus) profiles: a top axis that maps the pixel/radius x-axis to d-spacing, styled to match the primary axes (same color, centered title). It appears only when the geometry is calibrated (distance, pixel size, energy) and, for radial profiles, only when the ROI is centered on the beam.
- Added automatic feature detection on those profiles: a lightweight 1D peak finder marks prominent peaks and labels each with its resolution, so you can read d-spacing straight off the diffraction features.
- Added a d (Å) ↔ Q (1/nm) unit toggle in the profile plot's settings menu (default d, with Q = 2π/d). The choice drives both the axis ticks and the peak labels; Q yields evenly spaced ticks since it is linear in reciprocal space.
- Added a "Center on beam" button for circle/annulus ROIs that snaps the ROI center onto the beam center, making the radial profile's resolution axis exact.

### Notes

- ALBIS `0.10.2` teaches the ROI profiles to speak resolution: a d-spacing/Q axis, auto-labeled peaks, and one-click beam centering.
- This release is called: "Mind The Gap (Spacing)."

## [0.10.1] - 2026-06-28

### Added

- Added full keyboard navigation to the menu bar and dropdowns: Up/Down move between items, Home/End jump to the ends, Left/Right switch top-level menus, and ArrowDown opens a focused menu. Escape closes the menu and returns focus to its button; the "Save As…" submenu opens via Right/Enter/Space. Arrow keys are only claimed while a menu is open, so frame navigation is unaffected otherwise.
- Added ARIA semantics across the remaining interactive surfaces: the menu bar is a role=menubar/menu/menuitem tree, the command palette is a role=combobox + role=listbox with aria-activedescendant tracking, peak-finder rows carry descriptive labels and aria-pressed, and inspector group toggles report aria-expanded.
- Added `:focus-visible` focus rings to 15 interactive controls (menu/dropdown items, breadcrumbs, command palette, peak rows, inspector toggles, ROI/toolbar/rings/series buttons) so keyboard focus is visible everywhere.
- Added opt-in per-call fetch timeouts: image headers (30s), series and dataset scans (60s), and binary image/frame loads (120s).
- Added `THIRD_PARTY_LICENSES.md` plus verbatim Apache-2.0 and MPL-2.0 license texts, bundled into the packaged app via the PyInstaller spec, attributing every shipped dependency ahead of the MIT release.
- Added test suites for menu keyboard navigation, menu ARIA, command-palette ARIA, and the HTTP error/timeout layer.

### Changed

- HTTP requests now throw localized, structured errors (carrying status and detail) instead of raw "Request failed: 500" strings, including a friendly network-failure message. Added 7 `http.error.*` keys and 2 new ARIA i18n keys across all 13 locales.
- Decluttered the ROI panel: hid the duplicated status line when a region is active (the badge and stats grid already convey it), and gave the stats grid muted labels with a column divider for clearer hierarchy.

### Fixed

- Resolution-ring label collision avoidance now nudges crowded labels along the ring tangent (biased upward, away from the beamstop) instead of outward along the radius, so a label no longer flies past adjacent rings and stays attached to its own ring.
- Fixed a latent bug where a timed-out binary image/frame load was silently swallowed by the AbortError check, leaving the loading spinner up indefinitely.

### Notes

- ALBIS `0.10.1` is the accessibility and polish release: drive the menus from the keyboard, full screen-reader semantics, localized error messages, request timeouts, and third-party license attribution for the MIT release.
- This release is called: "Mind Your Manners (And Your Keyboard)."

## [0.10.0] - 2026-06-27

### Added

- Added animated GIF export for image series and multi-frame datasets (File → Export Animation…, the Playback popover's Export GIF…, or ⌘G). The dialog offers a frame range with a "use every Nth frame" step, full-image or visible-area region, output scale, playback speed, and a loop-forever toggle, with a live frame-count/dimension/size estimate. Frames are rendered client-side so the GIF matches the on-screen colormap, contrast, invert, mask, and saturation highlighting, using a dependency-free encoder that streams frames to keep memory bounded.
- Added direct manipulation of the resolution-ring overlay: drag the beam-center marker to reposition it (planar and geometry mode) and drag a ring in/out to change its d-spacing (planar mode), with a grab cursor and handle highlight on hover. Drags write back into the geometry input fields, keeping the inputs the single source of truth for validation and redraw.
- Added a geometry lock so manually corrected geometry persists while a live source (SIMPLON/remote/JFJ) is streaming, instead of being overwritten by every incoming frame. Includes a Live/Locked pill under the geometry inputs and a "Reset to live" control, and surfaces the geometry inputs at the top level instead of inside the collapsible submenu.
- Added a "Min. SNR" control to the Peak Finder (default 5; 0 restores intensity ranking).

### Changed

- Peak Finder now ranks spots by local signal-to-noise instead of brightest local maximum, estimating background from an annulus around each candidate via summed-area tables. It rejects noise sitting on a high background (beam stop, hot modules) and surfaces faint genuine reflections.
- Reviewed and corrected all 12 locale translations at native level: filled English gaps, fixed mistranslations (e.g. network "Port" rendered as harbor), and standardized Swiss German dialect.
- Restructured documentation ahead of 1.0.0: added a beginner Getting Started section to the README and split the Developer Guide into four focused, cross-linked docs (DEVELOPER_GUIDE, ARCHITECTURE, CODE_MAP, API_CONTRACTS).

### Fixed

- Auto contrast now rejects detached extreme-pixel clusters (e.g. summed gap/dead-pixel sentinels) that previously dragged the 99.9th percentile into orbit and blew the whole image out to white, while preserving isolated bright Bragg peaks.
- Fixed the update check in packaged builds by verifying TLS against the bundled certifi CA bundle.
- Capped the default ROI Line/Annulus/Circle projection plot height (120px) so it matches the box and histogram plots instead of stretching to fill the side panel.

### Notes

- ALBIS `0.10.0` is the direct-manipulation release: grab the rings, drag the beam center, lock your geometry against live frames, and export the whole series as a GIF.
- This release is called: "Grab It And Drag It."

## [0.9.15] - 2026-06-24

### Added

- Added a toast notification system so failures, warnings, and completion confirmations are surfaced to the user instead of only updating the footer status pill.
- Added a native Save As dialog using the File System Access API, with real folder selection and overwrite confirmation (falls back to a filename-only download on browsers without the API).
- Added promise-based in-app modal prompt/confirm dialogs that replace the native browser `prompt()`/`confirm()` boxes.
- Added a frontend architecture section to the Developer Guide (layered mental model, wiring patterns, and a worked example) for new contributors.

### Changed

- Consolidated the File menu into a single Save As submenu (Full Image / Visible Area / Viewer Window) plus a top-level Convert Dataset action, removing the redundant Export submenu.
- Localized the About dialog and remaining input placeholders, and simplified the page and About titles.
- Renamed the ALBIS backronym to drop "AI-engineered".

### Fixed

- Fixed the misleading Save As path field: browser downloads always discarded the typed directory, so Save As now opens a real native save dialog where the chosen folder is honored.
- Fixed a backend type annotation (`logger: any` -> `Any`) and added tooltips explaining when the mask toggles are disabled.

### Notes

- ALBIS `0.9.15` is the polish-and-feedback release: the app now talks back, Save As can actually pick a folder, and the menus stopped doing the same job twice.
- This release is called: "The App Finally Talks Back."

## [0.9.14] - 2026-06-04

### Added

- Added linked viewer windows so multiple ALBIS browser windows can synchronize the same image-space view.
- Added live position synchronization while panning, zooming, using the overview, or changing the viewport.
- Added selectable sync options for Position, Contrast, and ROI, with all three enabled by default.
- Added contrast synchronization for levels, auto-scale state, colormap, and invert mode.
- Added ROI selection synchronization for line, box, circle, and annulus geometry.

### Fixed

- Fixed zoomed-out linked views so synchronized image centers preserve the same image-space location even when the rendered image is smaller than the viewport.
- Fixed Windows release signing so unsigned Windows builds correctly skip the signing step when no Windows signing secrets are configured.

### Notes

- ALBIS `0.9.14` is the long-requested window synchronization release: open two viewers, link them, and stop manually chasing the same detector pixel twice.
- This release is called: "Happy Birthday, Tilman."
- This release is also called: "The Windows Finally Talk To Each Other."

## [0.9.13] - 2026-06-04

### Added

- Added fixed-bin controls for ROI histograms, with Auto bins plus selectable manual bin counts.
- Added per-plot settings menus for ROI X/Y profiles and histograms, including manual X/Y axis minimum/maximum controls and per-plot log scale toggles.
- Added Azure Artifact Signing support for Windows CI signing, including GitHub OIDC login, SignTool/dlib setup, and Inno Setup uninstaller signing.

### Changed

- ROI plot controls now live in each plot's cog menu; histogram bins and scale settings share one menu, and the old global Log plot/Autoscale checkboxes were removed.
- Axis spinner changes now redraw plots continuously while values are adjusted.
- Refreshed GitHub Actions, Python, and npm dependency pins for release/tooling maintenance.

### Fixed

- ROI histogram y-axis minimum is clamped at zero so count plots no longer imply negative counts.
- Fixed per-plot log toggles so log mode applies to the selected ROI plot.
- Fixed ROI plot settings menus so they remain open when clicked and can extend beyond the plot area without clipping.
- Fixed release input verification so optional Windows/macOS signing configurations only fail when partially configured.
- Fixed dev npm audit findings.

### Notes

- ALBIS `0.9.13` is the ROI plot tune-up: histograms get sane floors, plots get their own settings, and axis limits finally sit where the user can reach them.
- This release is called: "Cogs, Logs, and Zero Floors."
- This release is called: "Histogram, but Make It Behave."

## [0.9.12] - 2026-06-02

### Added

- Added **File -> Convert Dataset...** for batch conversion of HDF5 datasets and image series to TIFF or CBF.
- Added Dectris-style TIFF header metadata in private tag `0xC7F8` for exported detector metadata.
- Added miniCBF-style header contents for CBF exports, including detector, pixel size, exposure, wavelength/energy, distance, beam center, and angle metadata when available.
- Added `Cmd+Shift+X` / `Ctrl+Shift+X` as a keyboard shortcut for dataset conversion.

### Changed

- TIFF and CBF exports now write signed integer images and use `-1` for module gaps and `-2` for bad or saturated pixels.
- Converted export outputs can be opened directly from the completed export action.
- Localized the new data-export UI strings across shipped locales.

### Fixed

- Preserved Dectris/Jungfrau saturated sentinel pixels as `-2` instead of expanding exported images to 64-bit integer data.
- Handled Dectris/Jungfrau sensor-thickness metadata that reports micrometer values with a meter unit.
- Fixed the data-export dialog close behavior after opening the first converted output image.

### Notes

- ALBIS `0.9.12` is the data-export release: datasets go out as TIFF or CBF, detector headers come along for the ride, and gap/bad pixels keep their detector conventions.
- This release is called: "Mind the Gaps, Export the Frames."
- This release is called: "Header, I Barely Know Her."

## [0.9.11] - 2026-05-21

### Fixed

- Tightened macOS distribution signing so public releases require Developer ID notarization secrets, CI verifies notarized artifacts, and zipped apps are rebuilt after stapling.

## [0.9.10] - 2026-05-19

### Added

- Added clearer drag-and-drop overlays so remote sessions explicitly say dropped files will be uploaded.

### Changed

- Local browser sessions now disable drag-and-drop uploads and point users to **File -> Open...** so detector data opens from its existing path instead of being copied.
- Refined pointer-anchored zoom behavior so zooming feels steadier around the pixel you are inspecting.
- Saturated pixels now use a cyan overlay for better visual separation from other masks and highlights.
- Refreshed backend and frontend dependency pins, including `cbor2`, Python package updates, and `jsdom`.

### Fixed

- Fixed macOS picker support for `.cbf.gz` files.

### Notes

- ALBIS `0.9.10` is the "no accidental data cloning" release: drag-and-drop now says what it means, local data stays where it lives, and remote uploads get a proper signpost.
- This release is called: "Drop Responsibly."
- This release is called: "Look, Don't Duplicate."

## [0.9.9] - 2026-04-27

### Fixed

- Fixed viewport pan bounds so zoomed detector images no longer snap back toward the edge when you try to center the top or side rows.
- Fixed the high-zoom visibility guard so it keeps only a small sliver of the image reachable instead of forcing a large fraction of the frame to remain on screen.

### Notes

- ALBIS `0.9.9` is a small but satisfying release: less fighting at the detector edge, less surprise snapping, and more of the image exactly where you want it.
- This release is called: "No More Top-Edge Tantrums."
- This release is called: "Zoom In, Stay There."

## [0.9.8] - 2026-04-27

### Added

- Added an in-app backend log viewer so packaged ALBIS builds can inspect backend logs without leaving the app.

### Changed

- Reworked the web file picker with better navigation, richer file metadata, series-aware browsing, geometry-file filters, and translated modal copy across shipped locales.
- Refreshed backend and frontend dependency pins, including `fastapi`, `uvicorn`, `python-multipart`, `eslint`, and `vitest`.

### Fixed

- Fixed circular ROI placement so centers can sit just outside the image while mask, interaction, and viewport behavior stay aligned.
- Fixed playback-era UI regressions affecting the peak finder table, watch-folder toggling after returning to file mode, and ROI hover tooltips.
- Fixed Firefox rendering failures on integer-texture paths by avoiding a WebGL upload mode it rejects.

### Notes

- This is a test release packed with small quality-of-life improvements and bug fixes.
- This release is called: "Tiny Tweaks, Better Beamtime."
- This release is called: "Logs in-app, ROIs off-road, Firefox less dramatic."

## [0.9.7] - 2026-04-09

### Changed

- Windows interactive installs now always show the destination page while keeping the default per-user install path.
- Windows installer metadata now uses a stable `AppId=ALBIS`, adds publisher/support/update links, and shows the ALBIS icon in Add/Remove Programs.
- Windows packaging now signs the generated Inno uninstaller when signing secrets are configured, and installer smoke coverage verifies that signature before uninstall.
- Windows installer and uninstaller now detect running `ALBIS.exe` instances, request a graceful shutdown first, and fall back to `taskkill` so upgrades and uninstall are less likely to fail on the background process.

## [0.9.6] - 2026-04-08

### Fixed

- Fixed Windows native file picking in packaged builds by switching the local picker path from Tk to a PowerShell/WinForms dialog that does not fail in FastAPI worker threads.
- Fixed repeated Open File clicks from launching overlapping picker requests while the first picker is still active.

### Notes

- This release is called: "Pick Me, Maybe."
- This release is called: "Less fallback browser, more actual file picker."

## [0.9.5] - 2026-04-08

### Added

- Added pauseable live history for live sources so recent frames can be inspected without immediately snapping back to the newest image.
- Added a confirmation step before enabling external access from the settings dialog.
- Added packaged-binary smoke coverage that verifies the frontend module entrypoint is served as JavaScript.

### Changed

- Hardened backend shared-state services and root-scan cache startup behavior for more predictable runtime state.
- Tightened live-frame loading, playback, and autoload orchestration for live sources.
- Updated Vitest to `4.1.2` and refreshed desktop platform support documentation.

### Fixed

- Fixed Windows packaged builds that could open the browser window but leave the UI inert because `app.js` was served with the wrong MIME type.
- Fixed summed-output frame status handling and root scan cache warm-start behavior.
- Fixed the release checklist coverage command so the documented pytest invocation matches the enforced CI gate.

### Notes

- This release is called: "Pause, Breathe, Keep Scrolling."
- This release is called: "Same live stream, fewer mysteries, zero dead buttons."

## [0.9.4] - 2026-03-26

### Changed

- Startup now keeps its bound socket alive before handing control to Uvicorn, closing the race that could make launches fail on a just-claimed port.
- Startup timing now uses separate socket-ready and health-check budgets, so a slow import chain is less likely to consume the entire boot window.
- Series summing now estimates required disk space before writing HDF5 or TIFF outputs and aborts early when free space is too tight.
- Remote metadata parsing now rejects payloads larger than `1 MB` before JSON decode.
- Frontend loading and autoload polling now guard against stale-request and overlapping-tick races.

### Fixed

- Uploads to a read-only destination now fail explicitly with `HTTP 503` instead of silently redirecting files into temporary storage.
- HDF5 linked-stack traversal now logs skipped nodes and broken links instead of swallowing those failures invisibly.
- Logging fallback no longer crashes startup if its temporary-directory fallback cannot be created.

### Notes

- This release is called: "No More Ghost Writes."
- This release is called: "Start Fast, Fail Loud, Keep Your Data."

## [0.9.3] - 2026-03-25

### Added

- Added a manual in-app release check that queries GitHub for the latest ALBIS release and links directly to the release page.
- Added `scripts/bootstrap_macos_signing_ci.sh` plus developer-guide coverage for one-step macOS signing and optional notarization secret bootstrap via `gh`.

### Changed

- Pixel-value overlays now render labels all-or-none when cells are too cramped, avoiding half-visible numbers across detector tiles.
- Refreshed backend and frontend dependency pins, including `fastapi`, `cbor2`, `pyzmq`, `eslint`, `jsdom`, and `vitest`.

### Fixed

- Manual update checks now fall back cleanly when GitHub release metadata is missing, invalid, or times out.

### Notes

- This release is called: "Check Yourself Before You Tag Yourself."
- This release is called: "Fresh deps, tidy labels, and a slightly smug updater."

## [0.9.2] - 2026-03-25

### Added

- Added manual Pilatus 12M geometry overrides for detector-center and distance workflows.
- Summed HDF5 outputs now embed the effective geometry used for downstream ring analysis.

### Changed

- Pixel-value overlays now format float datasets more sensibly and reduce label density when text would spill across cell boundaries.
- Refined non-English UI copy further, including broader translation cleanups and Swiss German polish.

### Fixed

- Refreshed the pinned Docker Python base image and runtime package/toolchain upgrades so the GHCR publish scan no longer fails on stale Debian, `setuptools`, and `wheel` CVEs.
- Fixed HDF5 manual geometry ring loading for ring overlays and metadata-driven geometry workflows.
- Fixed ROI plot redraw behavior after panel resizes.
- Fixed export overlay and autoload regression handling.

### Notes

- This release is called: "Sharper labels, steadier rings."
- This release is called: "Now with fewer overlapping numbers and fewer reasons to squint."

## [0.9.1] - 2026-03-19

### Added

- Added geometry-aware resolution rings for Dectris Pilatus 12M CBF images, using DIALS `imported.expt` detector geometry for the C-shaped vacuum detector layout.
- Added installer-path smoke coverage for Windows installers and mounted macOS DMGs in artifact/release workflows.
- Added pinned AppImage installation tooling with checksum verification for Linux packaging workflows.

### Changed

- Pilatus 12M geometry mode now supports manual beam-center and detector-distance adjustments, and default rings now use `1.0`, `3.67`, and `11.01 Å`.
- Raised enforced backend coverage gates from `20%` to `50%` across CI, artifact validation, release verification, and contributor docs.
- Pinned backend runtime dependencies and PyInstaller build inputs for more reproducible source, packaging, and Docker builds.
- Refactored the Docker image to a pinned multi-stage build that runs as a dedicated non-root user.
- Updated README, release docs, and the power-user guide to position ALBIS `1.0` as a local-first desktop app for localhost and trusted lab/LAN use.
- Tag releases now require Linux signing credentials, while Windows code signing and macOS signing/notarization remain optional unless configured.

### Fixed

- Fixed FileWriter2 pixel mask loading.
- Fixed Docker runtime file access when mounted data is read-only.

### Security

- Security reporting now points to GitHub private vulnerability reporting instead of public issues, with supported-version and response-target guidance.

### Notes

- This release is called: "Bent detector, straight rings."
- This release is called: "Curved hardware, less curved release math."

## [0.9.0] - 2026-03-13

### Added

- Added a translation review workflow with glossary, allowlist, technical-domain reporting, and CI visibility for locale QA.
- Added committed desktop icon assets for Linux, Windows, and macOS packaging, including prebuilt `.ico` and `.icns` bundles.

### Changed

- Refined technical terminology and UI wording across German, Swiss German, Swedish, Danish, French, Spanish, Italian, Portuguese, Japanese, and Simplified Chinese locales.
- Updated desktop packaging and runtime asset wiring to use the new icon set consistently across app builds and frontend-served assets.

### Fixed

- macOS x64 release packaging now retries DMG creation when `hdiutil` hits a transient `Resource busy` failure on GitHub runners.

### Notes

- This release is called: "Icons aligned, translations sharpened."
- This release is called: "From workflow dry-run to release-ready."

## [0.8.17] - 2026-03-13

### Added

- Frontend locale coverage now includes `en`, `zh-CN`, `ja`, `fr`, `es`, `it`, `pt`, `rm`, `de`, `sv`, `da`, `mi`, and `gsw`.
- Added first-pass UI translations for French, Spanish, Italian, Portuguese, Romansh, German, Swedish, Danish, Māori, and Swiss German.

### Changed

- Swiss German (`gsw`) copy now reads more consistently in Basel-style wording across the splash screen, menus, and series workflow.
- German locale wording now uses informal phrasing throughout the UI.

### Fixed

- Startup language selection now respects persisted backend preferences instead of sticking to an inferred browser fallback.
- Language switching now refreshes playback controls, splash-screen status text, and dynamic file/dataset placeholders immediately.
- Added locale integrity coverage for key parity, placeholder-token parity, and expanded alias normalization across all shipped locales.

### Notes

- This release is called: "One beamline, thirteen tongues."
- This release is called: "Kia ora, Grüezi, bonjour, and please mind the diffraction peaks."

## [0.8.16] - 2026-03-13

### Added

- Multilingual UI support across key viewer surfaces with `en`, `zh-CN`, and `ja` locales.
- Expanded localization for menus, tooltips, inspector/data panels, playback dropdowns, ROI overlays, and cursor readouts.

### Fixed

- Language switching now refreshes dynamic ROI labels immediately (no follow-up click required).
- Locale test fixture path resolution is now CI-safe across environments.
- Locale-specific CJK font fallback order now prefers Japanese glyph forms under `ja`.

### Notes

- This release is called: "Konnichiwa, Ni Hao, and welcome to ALBIS."
- This release is called: "One viewer, three languages, zero passport control."

## [0.8.15] - 2026-03-12

### Fixed

- Docker GHCR publish no longer fails on Trivy setup/runtime drift.
- Trivy release gate now ignores unfixed vulnerabilities while still failing on fixable `HIGH/CRITICAL` findings.
- Docker image build now upgrades `setuptools`, `wheel`, and `jaraco.context` to patched versions required by the Trivy gate.

### Notes

- This release is called: "Now scanning, still shipping."
- This release is called: "Red gate, green build."

## [0.8.14] - 2026-03-12

### Fixed

- Docker release publishing no longer fails in the Trivy setup phase due to stale Trivy binary resolution.
- Updated Docker publish scanning to use current `aquasecurity/trivy-action` with `version: latest`.

### Notes

- This release is called: "Scan me maybe."
- This release is called: "No more tripping before the Trivy starts."

## [0.8.13] - 2026-03-12

### Fixed

- Docker drag-and-drop now works even when data is mounted read-only (`:ro`).
- Upload handling now falls back to a writable container temp path (`/tmp/albis-uploads`) when `/app/data` cannot be written.
- Added regression coverage for read-only upload targets to prevent future Docker regressions.

### Notes

- This release is called: "Drop it like it's docked."
- This release is called: "Read-only mount, write-capable mood."

## [0.8.12] - 2026-03-12

### Added

- Dedicated Docker CI/release workflow (`.github/workflows/docker.yml`) with:
  - PR/branch validation build for `linux/amd64`.
  - Container smoke checks for `/api/health` and `/api/files` against mounted test data.
  - Tag-triggered GHCR publish pipeline for multi-arch images (`linux/amd64`, `linux/arm64`).
  - Release-blocking Trivy vulnerability gate for `HIGH,CRITICAL` findings.
- Docker documentation updates covering GHCR pull/run usage and published image tags.

### Fixed

- Docker backend-log UX now works in browser:
  - Help -> backend log keeps desktop open behavior when available.
  - Container/headless environments now fall back to opening `/api/log-file` in a new tab.

### Changed

- Docker image startup now runs via `uvicorn backend.app:app`, fixing package import issues in containers.
- Docker build dependencies now include native compiler toolchain support required for `dectris-compression` builds on ARM.

### Notes

- This release is called: "Container? Consider it contained."
- This release is called: "From 'it builds on my machine' to 'it builds in every machine-shaped box.'"

## [0.8.11] - 2026-03-12

### Added

- Linux artifacts ship with detached GPG signatures (`.sig`) for the `.tar.gz`, the `.AppImage` and the AppImage bundle.
- Series normalization modes, a warning when a median needs much memory, and output file names that say which operation made them.

### Changed

- Release signing accepts the key in more formats (base64, armored, escaped newlines), so a release no longer fails on how the key was stored.

## [0.8.10] - 2026-03-10

### Added

- `VERSION` as repository version source of truth.
- `albis.config.schema.json` for configuration schema validation in tooling.
- `albis.config.example.jsonc` as commented configuration template.
- `docs/configuration.md` with config lookup/normalization behavior and field reference.
- Release and security automation via GitHub workflows.
- Dependabot configuration for Python, npm, and GitHub Actions.
- `docs/RELEASE_CHECKLIST.md` with release dry-run and tagging steps.
- `docs/API_CONTRACTS.md` with binary-header semantics, status-code behavior, and integration guidance.
- API contract tests for strict request-body validation.
- Extended OpenAPI contract tests for binary payload/header endpoints and remote meta conflict response.

### Changed

- Backend runtime version now loads from `VERSION` via `backend/version.py`.
- Build metadata helper (`scripts/version_info.py`) now reads from `VERSION`.
- Frontend UI version display no longer hardcodes a static release value.
- Config normalization now rejects unknown sections/keys and invalid section value types.
- `system`, `analysis`, `stream`, `files`, `hdf5`, and `frames` routes now use explicit Pydantic request/response models.
- Binary download endpoints now publish explicit OpenAPI payload/header contracts (`octet-stream`, CSV, and metadata headers).
- Backend path-resolution and route workflows now include focused docstrings for maintainability and contributor onboarding.
- CI and release verification now enforce backend coverage with `pytest-cov` and `--cov-fail-under=20`.
- `docs/CODE_MAP.md` now reflects modular route/service architecture and contribution touchpoints.

## [0.8.9] - 2026-03-09

### Added

- Linux release assets now include `install_linux_appimage.sh` and `uninstall_linux.sh` so AppImage distribution is self-contained.

### Changed

- Windows installer now defaults to per-user install (`%LOCALAPPDATA%\Programs\ALBIS`) and runs without admin elevation.
- Linux AppImage packaging now includes the full PyInstaller runtime payload (including `_internal`), fixing missing `libpython3.10.so.1.0` at runtime.
- Artifact/release workflows now build and validate both Linux `.tar.gz` + `.AppImage` and Windows `.zip` + installer `.exe`.
- Release publish workflow now performs stronger asset checks and multi-step retry backoff for transient GitHub rate limits.
- Distribution variants now ship as architecture-explicit assets (`linux-x64`, `windows-x64`, `macos-arm64`, `macos-x64`) with stable target naming.
- Release and artifacts workflows now publish both installer and portable variants per supported OS.
- Packaging pipeline now includes per-artifact integrity checks, cross-platform packaged-binary smoke tests, and optional signing/notarization hooks.

### Notes

- This release is called: "No more scavenger hunts for missing runtime files."
- This release is called: "Now with fewer mysteries and more binaries."

## [0.8.2] - 2026-02-24

### Added

- UI facelift baseline for the `0.8` milestone.

### Changed

- Backend/frontend architecture and tests expanded as part of the `0.7` to `0.8` refactoring track.

[Unreleased]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.51.0...HEAD
[0.51.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.50.2...v0.51.0
[0.50.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.50.1...v0.50.2
[0.50.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.50.0...v0.50.1
[0.50.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.49.1...v0.50.0
[0.49.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.49.0...v0.49.1
[0.49.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.48.1...v0.49.0
[0.48.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.48.0...v0.48.1
[0.48.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.47.0...v0.48.0
[0.47.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.46.0...v0.47.0
[0.46.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.45.1...v0.46.0
[0.45.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.45.0...v0.45.1
[0.45.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.44.0...v0.45.0
[0.44.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.43.0...v0.44.0
[0.43.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.42.4...v0.43.0
[0.42.4]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.42.3...v0.42.4
[0.42.3]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.42.2...v0.42.3
[0.42.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.42.1...v0.42.2
[0.42.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.42.0...v0.42.1
[0.42.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.41.0...v0.42.0
[0.41.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.40.0...v0.41.0
[0.40.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.39.1...v0.40.0
[0.39.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.39.0...v0.39.1
[0.39.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.38.1...v0.39.0
[0.38.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.38.0...v0.38.1
[0.38.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.37.0...v0.38.0
[0.37.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.36.1...v0.37.0
[0.36.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.36.0...v0.36.1
[0.36.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.35.0...v0.36.0
[0.35.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.34.1...v0.35.0
[0.34.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.34.0...v0.34.1
[0.34.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.33.1...v0.34.0
[0.33.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.33.0...v0.33.1
[0.33.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.32.0...v0.33.0
[0.32.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.31.0...v0.32.0
[0.31.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.30.1...v0.31.0
[0.30.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.30.0...v0.30.1
[0.30.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.29.2...v0.30.0
[0.29.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.29.1...v0.29.2
[0.29.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.29.0...v0.29.1
[0.29.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.28.0...v0.29.0
[0.28.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.27.0...v0.28.0
[0.27.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.5...v0.27.0
[0.26.5]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.4...v0.26.5
[0.26.4]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.3...v0.26.4
[0.26.3]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.2...v0.26.3
[0.26.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.1...v0.26.2
[0.26.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.26.0...v0.26.1
[0.26.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.25.2...v0.26.0
[0.25.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.25.1...v0.25.2
[0.25.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.25.0...v0.25.1
[0.25.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.24.2...v0.25.0
[0.24.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.24.1...v0.24.2
[0.24.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.24.0...v0.24.1
[0.24.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.23.1...v0.24.0
[0.23.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.23.0...v0.23.1
[0.23.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.22.1...v0.23.0
[0.22.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.22.0...v0.22.1
[0.22.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.21.1...v0.22.0
[0.21.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.21.0...v0.21.1
[0.21.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.20.2...v0.21.0
[0.20.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.20.1...v0.20.2
[0.20.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.18.2...v0.19.0
[0.18.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.18.1...v0.18.2
[0.18.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.17.1...v0.18.0
[0.17.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.17.0...v0.17.1
[0.17.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.9...v0.11.0
[0.10.9]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.8...v0.10.9
[0.10.8]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.7...v0.10.8
[0.10.7]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.6...v0.10.7
[0.10.6]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.5...v0.10.6
[0.10.5]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.4...v0.10.5
[0.10.4]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.3...v0.10.4
[0.10.3]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.2...v0.10.3
[0.10.2]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.1...v0.10.2
[0.10.1]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.9.15...v0.10.0
[0.9.15]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.9.14...v0.9.15
[0.9.14]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.9.13...v0.9.14
[0.9.13]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.9.12...v0.9.13
[0.9.12]: https://github.com/SaschaAndresGrimm/ALBIS/compare/v0.9.11...v0.9.12
[0.9.11]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.11
[0.9.10]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.10
[0.9.9]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.9
[0.9.8]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.8
[0.9.7]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.7
[0.9.6]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.6
[0.9.5]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.5
[0.9.4]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.4
[0.9.3]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.3
[0.9.2]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.2
[0.9.1]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.1
[0.9.0]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.9.0
[0.8.17]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.17
[0.8.16]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.16
[0.8.15]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.15
[0.8.14]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.14
[0.8.13]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.13
[0.8.12]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.12
[0.8.11]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.11
[0.8.10]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.10
[0.8.9]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.9
[0.8.2]: https://github.com/SaschaAndresGrimm/ALBIS/releases/tag/v0.8.2
