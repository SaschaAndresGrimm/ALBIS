# ALBIS User Guide

ALBIS is a free, open-source viewer for DECTRIS detector data, in the style of ALBULA. It opens HDF5 stacks, TIFF, CBF, EDF and MYTHEN acquisitions, follows a running experiment live, and runs on your own computer or on the machine that holds the data, viewed from a browser elsewhere.

**New to ALBIS?** Start with [Getting started](#getting-started): ten minutes
with a small example dataset, from opening a file to saving a picture. The
rest of the guide is organised by what you are trying to do, not by where the
buttons live. Each section is self-contained — jump to the one that matches
your task. Words you may not know are explained in the
[Glossary](#glossary).

If you only want to install ALBIS, see the [README](../README.md). If you are
configuring a server, scripting against the API, or running in Docker, see the
[Power User Guide](POWER_USER_GUIDE.md). Press **F1** inside ALBIS for a short
reference of the same material.

## Contents

**Start here**

- [Getting started](#getting-started)

**Everyday tasks**

- [Open your data](#open-your-data)
- [Move through a series](#move-through-a-series)
- [Make the image readable](#make-the-image-readable)
- [Measure a region](#measure-a-region)
- [Resolution rings and reflections](#resolution-rings-and-reflections)
- [Min/Max Finder](#minmax-finder)
- [XDS results](#xds-results)
- [Get data back out](#get-data-back-out)
- [Compare two views](#compare-two-views)

**Specialised tools**

- [Detector geometry](#detector-geometry)
- [Flatfield correction](#flatfield-correction)
- [Fill gaps and defective pixels](#fill-gaps-and-defective-pixels)
- [Combine frames](#combine-frames)
- [Follow a running experiment](#follow-a-running-experiment)
- [Pixel masks (beta)](#pixel-masks-beta)
- [Test a detector (beta)](#test-a-detector-beta)
- [Show only the tools you use](#show-only-the-tools-you-use)
- [Light or dark](#light-or-dark)
- [Work from another machine](#work-from-another-machine)

**Reference**

- [Keyboard shortcuts](#keyboard-shortcuts)
- [Quit ALBIS](#quit-albis)
- [Update ALBIS](#update-albis)
- [What ALBIS sends over the network](#what-albis-sends-over-the-network)
- [When something looks wrong](#when-something-looks-wrong)
- [Glossary](#glossary)

---

## Getting started

This walk-through uses the example data the ALBIS project tests with: ten
images of an insulin crystal, taken with a PILATUS 300K detector while the
crystal turned by 0.1° per image. Every picture in this guide shows them, so
what you see on your screen should match.

### 1. Get the example data

Download [`albis-example-data.zip`](https://github.com/SaschaAndresGrimm/ALBIS/raw/main/testdata/albis-example-data.zip)
(1.5 MB) and unzip it. It holds ten files, `in16c_010001.cbf` to
`in16c_010010.cbf`; keep them together in one folder. One file is enough for
an image; all ten make a series you can step through.

### 2. Open the first image

Start ALBIS ([README](../README.md) says how to install it). It opens in your
web browser, with nothing loaded yet:

![ALBIS before a file is opened, with the Open file button under the ALBIS logo](images/user-guide/start-window.webp)

Click **Open file** (or **File → Open…**, `⌘O` on a Mac, `Ctrl+O` elsewhere)
and choose `in16c_010001.cbf`. ALBIS recognises the other nine as the same
series: the top of the window says **in16c_010001.cbf 1 / 10**.

### 3. Find your way around

![The ALBIS window with the insulin image open, six parts numbered](images/user-guide/window-overview.webp)

1. **Header** — **File**, **Settings** and **Help** on the left, the file and
   frame shown in the middle, and on the right linking windows, pixel values
   (**123**), the magnifier, full screen and the panel button, which shows and
   hides the side panel (or press `M`).
2. **Timeline** — under the image, for a series: previous and next frame,
   play, the frame slider across the full width, the frame number and
   **Playback**. A single image has no timeline.
3. **The image** — scroll to zoom, drag to pan, right-drag to draw a region.
4. **Side panel** — docked on the right: the **View**, **Data** and
   **Analysis** tabs, and **Detector** when it is switched on. Drag its left
   edge to make it wider or narrower; the image uses the rest of the window.
5. **Histogram** — contrast and colour map, in the View tab.
6. **Status line** — at the very bottom: what ALBIS is doing, the zoom, and
   the pixel under the mouse (X, Y, its value and its resolution). On the
   right it shows **OFFLINE** if the connection to the ALBIS server is lost.

On the image, the dark spots are **reflections**: X-rays diffracted by the
crystal. The two black bands are the **gaps** between the detector's three
modules, where there are no pixels. The pale streak from the middle is the
shadow of the beamstop, which keeps the direct beam off the detector. In the
default colour map, **ALBULA HDR**, white is few counts, black many, and red
the most.

### 4. Step through the series

![The timeline under the image, showing frame 4 of the series](images/user-guide/toolbar.webp)

Press `→` to go to the next image and `←` to go back, or drag the frame
slider in the timeline under the image. As the crystal turns, some
reflections fade and others appear. **▶** plays the series; **Playback** sets
how fast.

A weak signal shows better over several frames. The button next to the frame
number, **1 frame** at first, shows that many consecutive frames as one: click
it and type a count, or pick **2**, **5**, **10**, **20**, **50** or **100**.
With **10** at frame 121 you see frames 121 to 130 added together, the button
reads **Sum 10** and the timeline **121–130 / 3600**. `[` and `]` take fewer or
more frames (1, 2, 5, 10, 20 … 1000). **Mean** instead of **Sum** averages
them, which keeps counts per frame, so the contrast stays comparable with a
single frame; **Single frame** goes back. The step goes along, so `←` `→`,
**◀** **▶** and playback move ten frames at a time and show each frame once; set **Step**
under **Playback** to something else, such as 1, for a sliding window. While
frames are combined, the footer says so (**Sum of 10 frames**; click it to
change), and every statistic, profile and pixel value is that of the combined
image. Gaps and defective pixels stay masked, also the -1 and -2 of a PILATUS
CBF. At the end of the series the last window holds the frames left. This
works for frames in one HDF5 file and for a series of one file per frame (CBF,
TIFF, EDF), not for a live detector. ALBIS remembers the count and **Sum** or
**Mean** for the next start, so finely sliced data opens summed the way you
last looked at it. To write a sum to a file, use
[Combine frames](#combine-frames).

### 5. Make the spots easier to see

![The Histogram section with the BG and FG markers](images/user-guide/histogram.webp)

The **Histogram**, in the **View** tab, shows how many pixels have each value.
**BG** (background) and **FG** (foreground) set the range the colours are
spread over. **Auto**, lit, picks them for each image. Drag the yellow **FG**
marker to the left, and weak reflections turn darker; double-click the colour
bar under the histogram to go back to Auto. Try another **Color Map**, such as
**Viridis**.

Scroll on the image to zoom in where the mouse is, drag to move around, and
press **Fit to Window** in the **View** section to see the whole image again.

### 6. Look closer

![The magnifier over a module gap and some reflections](images/user-guide/magnifier.webp)

Hold `Z` and a magnifier follows the mouse, showing each pixel as a square.
Next to the mouse, ALBIS shows the pixel's value and its **d**, the resolution
that position on the detector stands for. Let go of `Z` to hide it.

### 7. Measure along a line

![A line ROI from the beam outwards, with its line profile](images/user-guide/roi.webp)

1. Open the **Analysis** tab.
2. Switch on **Statistics and ROI** with the switch in its title.
3. Choose **Line ROI**.
4. Right-drag on the image from near the centre outwards.

The section now lists the statistics of the pixels under the line, and the
**Line Profile** plots their values along it: each peak is a reflection the
line crosses, labelled with its d-spacing in Å.

### 8. Save a picture

![The Export Image dialog](images/user-guide/export-image.webp)

**File → Export Image…** writes the image as a PNG, enlarged so that each
detector pixel stays a sharp square, ready for a slide. Choose **Export PNG**.

### Where to go next

| You want to | Read |
| --- | --- |
| Open HDF5 files and choose a dataset | [Open your data](#open-your-data) |
| See which resolution a ring of spots is at, and find the spots | [Resolution rings and reflections](#resolution-rings-and-reflections) |
| Fill the gaps between modules | [Fill gaps and defective pixels](#fill-gaps-and-defective-pixels) |
| Watch images arrive from a detector | [Follow a running experiment](#follow-a-running-experiment) |
| Save frames for other programs | [Get data back out](#get-data-back-out) |
| Do everything from the keyboard | [Keyboard shortcuts](#keyboard-shortcuts) |

---

## Open your data

**File → Open…** (`⌘O` / `Ctrl+O`), or **Open file** in the middle of an
empty window, opens a file dialog. It opens in the data root
(**Settings → Data → Data root**), and after that in the folder of the last
file you opened, until ALBIS is restarted. ALBIS reads:

| What you have | What to open |
| --- | --- |
| An HDF5 stack (filewriter1 or filewriter2) | the `_master.h5`, or a `_data_*.h5` directly |
| A NeXus collection (Diamond's Eiger beamlines) | the `.nxs`, or a `_000001.h5` directly |
| Single images | `.tif` / `.tiff`, `.cbf`, `.cbf.gz`, `.edf` |
| A numbered image series | any one file — ALBIS finds its siblings |
| A MYTHEN(2) acquisition | the acquisition's `.cfg` file |

A data file opened on its own — a DECTRIS `_data_000001.h5`, or Odin's
`_000001.h5` — holds frames but no energy, distance, pixel size, beam centre or
pixel mask. ALBIS takes those from the collection's other files in the same folder:
the `.nxs` (also one named like `_w00001.nxs`), then `_master.h5`, then `_meta.h5`.
The resolution rings then work without entering the geometry by hand, and the
detector's gaps are masked. Opening the
`.nxs` or `_master.h5` itself shows every frame of the collection rather than one
file's share of them.

A numbered series such as `scan_00001.cbf … scan_00500.cbf` is recognised from
one member: open any of them and the frame slider covers the whole series. In
the file browser, a series is collapsed to a single entry so a folder of
thousands of frames stays readable. A NeXus collection is shown as its `.nxs`, with its
data and meta files under it, since that is the file that opens all of its frames.

A **MYTHEN(2)** acquisition is a folder holding one `.cfg` descriptor and one
`FrameNNNN.dat` per exposure. Open the `.cfg` and the whole run is assembled
into a single image: channel across, frame down, counts as intensity.

### Watching a series that is still being written

You can open an HDF5 stack while the detector is still writing it. ALBIS reads
the frames flushed so far, and then keeps up: the frame slider grows as the
acquisition does, and the status line says how many frames have arrived. The
frame you are looking at, the playback position and the mask are left alone
while that happens — following a run does not mean being dragged back to the
first frame every second.

When the filewriter closes the file, ALBIS notices and stops asking. Nothing to
switch on, and nothing to switch off afterwards.

### Open Recent

**File → Open Recent** lists the last ten files you opened, newest first, so
yesterday's dataset is two clicks away instead of a walk back through the file
browser. The list survives closing the browser, and **Clear Recent Files**
empties it. Files loaded by a watched folder or a live stream are not listed —
those are frames that arrived, not files you chose. An entry that can no longer
be opened (a cleared scratch directory, an unplugged mount) says so and removes
itself.

### Choosing the dataset and threshold

An HDF5 file usually contains more than one dataset. The **Data** tab lists the
image-capable ones; pick the one you want. The detector's own arrays, such as
the flatfield and the pixel mask, are listed after the images in a **Detector
calibration** group: you can open them, but ALBIS never picks one for you. A
lookup table, such as the count-rate correction table, is not an image and is
not listed; find it in the **File Inspector**.

![The Data tab's Data Source section, with a CBF series file selected](images/user-guide/data-tab.webp)
 Multi-threshold (multi-channel) data
gains a **Threshold** selector in the timeline, and `⌘K → Threshold: Next` steps
between channels without leaving the keyboard.

### Look inside an HDF5 file

The **File Inspector**, at the bottom of the **Data** tab, shows what an HDF5
file holds besides its images: the detector's settings, the time of each frame,
whatever the beamline wrote alongside. It appears when an HDF5 file is open.

![The File Inspector with a per-frame flux array selected: the tree, the path, the summary line, minimum, maximum and mean, and a line chart with a dip in the middle](images/user-guide/file-inspector.webp)

- **Browse.** Click a group to open it. A field that holds a single value shows
  it right in the tree, with its unit.
- **Search.** Type part of a name; the matches take the tree's place, with
  what you typed highlighted. Pick one to jump to it in the tree.
- **Read.** Under the path: type, shape, data type and unit on one line, then
  the value. An array of numbers adds its minimum, maximum and mean, and a
  one-dimensional one a line chart; point at it to read the values. Other
  attributes follow.
- **Take it elsewhere.** **Show in viewer** opens a dataset the **Dataset**
  list offers. **Copy value**, the copy button beside the path, **View as
  JSON** and **Download CSV** take values to other programs.

<details>
<summary><b>Links, the keyboard and other details</b></summary>

- A link shows what it points to, with its target under the summary line; a
  link to a group opens like a group.
- Click a selected group again to close it. The arrow in front of a group
  opens and closes it without selecting it.
- Click a group in the path to go back up to it.
- From the keyboard: Tab into the tree, then ↑ and ↓ move, → and ← open and
  close groups, and Enter shows the details. In the search field, ↓ moves into
  the results, Enter picks one and Esc clears the search.
- Drag the tree's bottom-right corner to make it taller.
- A long attribute, such as a configuration stored as text, gets its own
  scrolling box, with JSON indented.

</details>

---

## Move through a series

![The timeline: previous, next and play, the frame slider at frame 4, the frame number and Playback](images/user-guide/toolbar.webp)

- The **slider**, across the timeline under the image, and the frame number
  field jump anywhere in the series.
- `←` and `→` step one frame.
- **Play** runs through the series; the **Playback** popover sets the rate in
  frames per second.

The chosen rate is a ceiling, not a promise. If frames arrive more slowly than
the rate, playback simply runs slower rather than skipping or stalling.

Frames you have already seen are kept in memory, so stepping back is instant
and costs no transfer. The budget is memory rather than a frame count, because
a frame ranges from about 4 MB on an EIGER 1M to about 18 MB on a 4M — set it in
**Settings → Viewer → Frame cache**, or to `0` to switch it off. Nothing is
cached while a live source is running, since the file may still be growing.

---

## Make the image readable

**Contrast** is the control you will reach for most.

- **Auto** under the histogram (lit, on by default) picks a sensible range for
  each frame. Click it to switch it off or back on.
- With it off, set **BG** and **FG** by hand to compare frames on a fixed
  scale — essential when judging whether a spot got stronger. Typing a value
  or dragging a marker switches Auto off by itself.
- **Shift + left-drag** on the image adjusts contrast and brightness directly:
  horizontal for contrast, vertical for brightness.
- In the **Histogram**, drag the **BG** and **FG** markers, or use the colour bar
  under it as a window: **drag** it to move the range along the values, keeping
  its width, **scroll** on it to widen or narrow the range, and
  **double-click** it for Auto Contrast.

![The Histogram section: the histogram with the BG and FG markers, the colour bar, the mask colour chips, Auto, BG and FG, the colour map, Apply mask and Mask saturated](images/user-guide/histogram.webp)

**Colour maps** are in the **View** tab: Grey Scale, Heat, Viridis, Magma,
Inferno, Cividis, Turbo, and **ALBULA HDR** for a high-dynamic-range look
familiar from ALBULA. **Invert Color** flips any of them.

**Zoom and pan**

- Mouse wheel zooms at the cursor: the pixel under it stays put.
- Left-drag pans, zoomed in or out, until only a narrow strip of the image is
  left in the window, so it cannot get lost.
- Double-click zooms in a step.
- **Fit to Window** in the View tab returns to the whole frame.
- **1:1** beside it shows each detector pixel on exactly one pixel of the
  screen: nothing is enlarged, shrunk or blended, so what you see is the data.
- The zoom counts screen pixels per detector pixel, on any display: 1x is
  the same as **1:1**, 2x puts each detector pixel on 2 × 2 screen pixels. On a
  Retina or other high-resolution screen this shows more of the image at 1x
  than before, when 1x meant one pixel of the page, which such a screen draws
  with 2 × 2 or 1.5 × 1.5 of its own. At a whole-number zoom every detector
  pixel is drawn exactly as wide as the next.
- The zoom slider beside them gives each doubling of the zoom the same length,
  so the zooms around 1x have room. Clicked, its arrow keys zoom by about a
  fifth per press — four presses double — and `Page Up` / `Page Down` double
  or halve. The slider and a typed zoom zoom about the middle of the view.
- The small image at the top of the View tab outlines what is in view. Click
  it to centre that spot, drag the outline to move, drag its corners or sides
  to zoom, and scroll over it to zoom about the middle.
- Resizing the window or opening and closing the side panel keeps the same
  spot in the middle.

**Magnifier.** Hold **Z** and a round lens at the mouse shows the pixels under it
enlarged — drawn from the data, so with the whole detector on screen you still
see each pixel as a crisp square. While it shows, the mouse wheel changes its
magnification (2× to 32×) and **Shift + wheel** its size; both are remembered.
The magnifier button in the header, or **View: Magnifier On/Off** in the command
palette, keeps it on. It uses the image's colour map, contrast and mask colours,
follows flatfield correction and inpainting, outlines the pixel under the mouse,
prints the pixel values once the lens makes them big enough to read (with
**Pixel values** on), and never appears in exports.

![The magnifier: a round lens at 4× over a module gap and reflections, with the cursor readout beside it](images/user-guide/magnifier.webp)

**Pixel values** — the **123** button in the header, beside the magnifier, or
**View: Pixel Values On/Off** in the command palette — prints the number in
each cell once you are zoomed in far enough to read them. How far, how many,
and their format are in **Settings → Viewer**.

**Cursor readout.** The status bar at the bottom shows the pixel under the
mouse: its position, value and, with a geometry, its resolution **d**; over an
[XDS reflection](#xds-results), the reflection follows as an entry of its own.
A small box beside the mouse shows the same for a glance, kept short so it does
not cover the pixels around the one you point at. **Settings → Viewer →
Readout beside the cursor** chooses what the box shows: **Short** (the pixel,
and a reflection's I/σ), **Full** (everything the status bar shows) or **Off**
(no box; the status bar still has it all).

**Masks.** At the end of the **Histogram** section, next to the colour map.
When the data carries a pixel mask, **Apply mask** hides module gaps
and defective pixels so they do not distort what you see or the statistics you
measure. **Mask saturated** does the same for pixels at the detector's
saturation value. Both are unavailable — and say so — when the loaded data
provides no mask or no saturation limit.

Masked pixels are drawn in their own colours, which ALBIS picks for each colour
map from colours that map never uses: on Viridis, for example, gaps stay black
while defective and saturated pixels turn magenta and red, because the map's
own dark blue and teal would look like values. ALBULA HDR keeps black gaps and
white saturated pixels, as ALBULA draws them. Under the histogram's colour bar, a chip for each class shows
its colour, dimmed when no such pixel is in the image. Click a chip to change
the colour: to one that stands out, or to one of the colour map's own — its low
end, middle or high end — to make that class blend into the image, gaps into
the background for instance. **Auto** in a chip's popover goes back for that
class; **Reset colours**, at the end of the row once a colour has been changed,
for all three. A gap that the file does not mark — no
mask, no -1 — is not known to be one, and is drawn from its value like any
other pixel.

---

## Measure a region

**In short:**

1. Open the **Analysis** tab and switch on **Statistics and ROI**.
2. Choose **Line ROI**, **Box ROI**, **Circle ROI** or **Annulus ROI**.
3. Right-drag on the image.
4. Read the statistics and the plots under it.

Everything here is in the **Analysis** tab, under **Statistics and ROI**.

Pick a **Mode** — Line, Box, Circle or Annulus — then **right-drag** on the
image to place the region. **Center on beam** snaps a circle or annulus to the
beam centre, which is usually what you want for powder rings.
**Whole frame**, next to **Clear ROI**, makes the region a box over the whole
frame, so the profiles and the histogram cover every pixel without dragging
from corner to corner. In Line, Circle or Annulus mode it switches to Box.

In Box and Line mode, **Start X**, **Start Y**, **End X** and **End Y** under the
mode menu give the region's ends in pixels. Type into them to place it exactly,
for example the same region on another file; the region moves once all four
are filled, and the fields follow it while you drag.

To move a region, drag its **centre handle** (a line: drag the line). The
corner, radius and end handles resize it, a box's edge handles move one of its
sides, and the cursor shows which a handle does. Inside the region a drag pans the image as anywhere else, so a large
region never gets in the way.

For the region you draw, ALBIS reports **min, max, sum, mean, median and
standard deviation**, along with a pixel census: total, gap, defective and
saturated. The census matters — a mean over a region half-covered by a module
gap is not a mean of anything, and the counts tell you when that is happening.

With no ROI drawn, the same statistics describe the whole image.

**Below BG**, **BG to FG** and **Above FG** split the same pixels by the
levels set in **View → Histogram**: how many lie below BG, from BG to FG (both
included), and above FG, each with its share; the labels name the levels
("BG 12 to FG 340"). They follow BG and FG as you
change them, and count only the ROI's pixels while one is drawn. On a frame
of more than two million pixels with fractional values (a float image, or any
image with flatfield correction on) they update once the levels stop moving,
and show **…** while a new frame is still being counted. With the **ALBULA
HDR** colour map, Above FG counts the pixels above FG, but the image does not
draw them all in one colour: that map compresses the values above FG instead
of clipping them.

![A line ROI drawn from the beam outwards, with its statistics and the line profile with d-spacings in the Analysis tab](images/user-guide/roi.webp)

Four plots accompany the region:

- **Line Profile** — intensity along a line ROI, with the X axis switchable to
  pixels, **d (Å)** or **Q (1/nm)**.
- **Profile along X / Y** — collapsed profiles of a box ROI.
- **3D View** — a box ROI as a surface, each pixel as high as its value, in
  the image's colours (like adxv's 3-D magnify window). It is off at first:
  tick the box in its title. Drag to turn it, **Shift**-drag or right-drag to
  move it, scroll to zoom and **Shift** + scroll to stretch the heights;
  double-click or **↺** resets the view. With the view selected, the arrow
  keys turn it and **+** and **−** zoom. **Wire mesh** draws only the grid;
  **Log height** keeps faint signal visible beside a strong spot. Hover over
  a point for its pixel and value. A box larger than 256 pixels on a side,
  such as **Whole frame** on a large detector, is shown in blocks, each as
  high as its highest pixel; the note under the view gives the block size.
  Gaps and defective pixels lie flat in their mask colours, saturated pixels
  stand at the top. The view needs WebGL2.

  To see it larger, click the window button in its title (between **↺** and
  the PNG export): the view opens in a window of its own, which you can make
  as large as a screen or move to a second one. It keeps following the box,
  the frame, the contrast and the colour map of the main window, so you can
  go on moving the box over the image and watch the peak in the large window.
  Meanwhile the card in the panel only says **Shown in its own window**;
  **Bring back**, closing the window or unticking **3D View** puts the view
  back in the panel. If nothing opens, the browser blocked the window: allow
  pop-ups for ALBIS. If the main window is closed or reloaded, the 3D window
  says so and has to be opened again from there.
- **ROI Histogram** — the value distribution, with automatic or fixed bins and
  a log count axis (on at first; switch it off in the plot's settings). It is
  off at first: tick the box in its title, under the profiles, and the plot
  opens there. When a few pixels lie far from the rest (a bright spot, a hot
  pixel), the histogram opens on the range of all but the outermost 0.1 % at
  each end, and a note in the top corner says how many pixels lie beyond it,
  for example "234 px at or above 198 →". Zoom or pan out to see them; reset
  the axes to come back. With whole-number data each bar spans the same number
  of whole values, and the tooltip names them ("20–41"); a bar is never
  narrower than one value, so fixed **Bins** over a short range of values
  gives fewer bars than asked for.

![The 3D View of a box ROI on a reflection: a lit surface in the image's colours, the reflection a tall peak, with the readout of its highest pixel](images/user-guide/roi-3d.webp)

Plot axes autoscale by default; switch to **Manual axes** to pin them while
stepping through frames, so the shape you are watching does not rescale
underneath you. Drag on a plot to pan, wheel over an axis to zoom, double-click
to reset. Dragging on an axis (on its numbers, left of or below the plot) pans
along that axis only, so the other one stays where it is; the cursor turns into
a two-way arrow and the axis is shaded while it is under the pointer.
Double-clicking an axis resets just that axis. Zooming out stops at the whole
data along x, and along y once the data fills a quarter of the plot (on a log
axis, once the axis reaches two decades past the data). Zoomed in far enough, a profile marks each
sample with a dot.

**Right-drag** (or **Ctrl-drag**) a box over a plot to zoom into it, as you
draw a region on the image; a flat box zooms along x only, a thin tall one
along y only. On a trackpad, pinch to zoom and swipe
sideways with two fingers to pan along x (Shift with a mouse wheel does the
same). **↶ Previous view** in the plot's header goes back one view after a
zoom, a pan or a reset. While you hover over a plot, a line and a dot mark
the sample the tooltip is reading.

The **Manual axes** tag on a plot is a button: click it to return that plot to
automatic axes (it then reads **Auto axes**), and click again to get back the
axes you had. Double-click or the plot's settings forget them instead.

The download button in a plot's header, next to its settings, saves that plot
as a PNG, as it is on screen, with its title and a line naming the file, the
frame and the ROI drawn above it.

**Copy**, next to **Export CSV**, puts the statistics on the clipboard as a
two-column table, with the full values rather than the rounded ones on
screen and the file, frame and ROI on the first lines. Paste it into a
spreadsheet or your notes.

**Export CSV** writes the plots you are looking at, for use elsewhere. Every
plot gets its own pair of columns side by side — a line profile its distance
and intensity, a histogram its intensity and count — because they do not share
an x axis and stacking them would stop the file being one table. Shorter series
simply end early. The comment lines above the table name the file, the frame,
the ROI, and the Below BG / BG to FG / Above FG counts with the levels they
were counted against. The file opens as a single table in Excel, Numbers and Origin,
and `pandas.read_csv(path, comment="#")` gives you a DataFrame directly.

The leading `#` lines name the ALBIS build, the file and frame, and the ROI the
numbers were measured over. Scalar statistics are not written: every one of them
can be recomputed from the exported columns.

---

## Resolution rings and reflections

**In short:**

1. Open the **Analysis** tab and switch on **Resolution Rings**.
2. Type the d-spacings you want in **Rings (Å)**, or pick a material such as
   ice under **Reference**.
3. Switch on **Peak Finder** to circle the reflections and list them.

Both need the [detector geometry](#detector-geometry); it is usually read from
the file.

**Resolution Rings** draws rings at the d-spacings you choose, from the values
in [Detector geometry](#detector-geometry); the line at the top of the section
shows them, and **Edit** goes there.

Enter the ring positions you want in **Rings (Å)**, as many as you need (up
to 16): **+ Add ring** adds a field, **×** removes one, and the list is sorted
by d when you leave it. **Clear** removes them all.
**Reference** draws the rings of a known material on top of yours: hexagonal
ice, first in the list and the quickest way to see whether ice is on an image;
a calibrant (Si, LaB6 and CeO2, as NIST SRM 640c, 660c and 674b: the other
issues of a standard differ by under a third of a pixel, so one of each is
listed, and hovering an entry names its source); a small-angle
calibrant (silver behenate, tetradecanol, PBBA); a metal (Al, Au, Ni, Pt); an
oxide or a mineral. Its rings are solid and magenta, labelled with the
material and hkl ("Al 111"); yours stay dashed and blue. Use it to check the
geometry on a calibrant image (the measured rings should sit on the drawn
ones) or to name rings that should not be there, such as those of an aluminium
window. Only the rings that fall on the detector are drawn, at most 60, nearest
the beam first. They cannot be dragged, **Clear** does not remove them, and
they are not part of the 16. Choose **None** to hide them. The d-spacings come
from [pyFAI](https://github.com/silx-kit/pyFAI)'s calibrant library.

The rings are remembered for the next session. On the image, a ring can also be
dragged to a new radius, on a multi-panel or tilted detector as on a flat one. Once rings are on, the cursor readout gains a **d**
value, so pointing at a feature tells you its resolution.

![Resolution rings at 10, 5, 3.3 and 2.5 Å and 30 found peaks circled on the image, with the peak table in the Analysis tab](images/user-guide/rings-peaks.webp)

**Peak Finder** detects reflections in the current frame. Set how many to look
for and a minimum signal-to-noise ratio; found peaks are listed with position,
intensity, SNR and resolution, and are drawn over the image. Selecting a row
highlights that peak.

---

## Min/Max Finder

**Min/Max Finder**, in the Analysis tab under **Peak Finder**, lists the
highest or lowest pixels of the frame on screen and draws a square around each
on the image: coral for the highest, cyan for the lowest.

Unlike the Peak Finder, it does not look for diffraction spots: a lone spike, a
pixel next to another hot one, or a pixel on a bright background all count.

- **Find** chooses the list: **Max** (highest first, pixels above zero only),
  **Min** (lowest first, zero and negative values included, since a dead pixel
  reads 0) or **Both**. Both shows the two lists in one table, the highest
  numbered ▲1, ▲2 … and the lowest ▼1, ▼2 ….
- **Pixels to find** sets how many per list, from 1 to 1000 (20 to start with).
- Masked pixels are left out, as the Peak Finder leaves them out, and so are
  saturated pixels while **Mask saturated** is on. Tick **Include masked
  pixels** to list them too; left in, the gaps between modules fill the
  **Min** list.
- **Ignore below** and **Ignore above** are optional cutoffs on the pixel
  value: a pixel below the first or above the second is left out, and one equal
  to a cutoff stays. Leave a box empty for no cutoff. On a frame with many
  zeros, enter 1 under **Ignore below** and **Min** lists the lowest pixels that
  read something.
- The list shows each pixel's position and value, and, once the data has a
  pixel mask, its mask value (`—` for an unmasked pixel).
- The line above the list names the highest or lowest pixel and where it is.
  When several pixels share that value it says how many instead: on a frame
  with little signal, the lowest value is 0 in most of the detector, and the
  pixels listed are just the first of them.
- Click a row to highlight that pixel in green, as in the Peak Finder:
  Shift-click adds the rows in between, ⌘-click (Ctrl-click) adds or removes
  one, and clicking the only highlighted row clears it. A highlighted pixel
  stays highlighted on the next frame while it is still in the list.
- **Export CSV** saves the list, with a `kind` column (`max` or `min`) and the
  file, frame and threshold it came from.

The list follows the frame: it updates on every new frame, during playback and
live viewing too, and when the mask changes.

To find dead, cold or hot pixels *compared with their surroundings* on a
uniform exposure, and mask them, use **Find bad pixels** in
[Pixel masks](#pixel-masks-beta) instead. The Min/Max Finder lists the
absolute extremes of one frame.

---

## XDS results

**In short:**

1. Open the data set, then the **Analysis** tab, and open **XDS Results**.
2. **Browse…** to the folder XDS wrote its files to (the one with `XDS.INP`,
   `CORRECT.LP`, `XDS_ASCII.HKL` …), type its path, or pick it under
   **Recent runs…**.
3. Switch the section on to see XDS's reflections on the image. The rings and
   the cursor's **d** already use XDS's refined geometry.

**XDS Results** shows an [XDS](https://xds.mr.mpg.de) processing run beside
the data it was made from. ALBIS reads the files XDS writes and changes none
of them; any of them may be missing, and what each missing one costs is listed
under **Statistics… → Files**. Once loaded, the run is shown by its folder's
name, with **Change…** to pick another and **Clear** to put it away.

**The run** lists the space group, cell, resolution and ISa, completeness, CC½
and the anomalous correlation from `CORRECT.LP`, and the beam centre and
distance XDS refined, with the data's own values beside them. When the data's
beam centre lies off the detector, as it does when a beamline never set it, the
line says so. **Statistics…** opens the details (below).

**Geometry.** **Use XDS geometry for rings and d** is on by default when XDS
refined the geometry: `GXPARM.XDS`, written after XDS's final refinement, if
the folder has it, else `XPARM.XDS` or the header of `XDS_ASCII.HKL`. The
resolution rings, the cursor's **d** and the Peak Finder's d column then use
XDS's beam centre, distance, detector orientation and beam direction, and the
geometry line of **Resolution Rings** is tagged *XDS*. A run with only
`XDS.INP` has starting values, not refined ones, so the box starts unticked
there. This leaves [Detector geometry](#detector-geometry)'s **Override
manually** alone; a geometry file you chose there yourself takes precedence
while its override is on, and the hint under the box says so. Untick the box
to go back to the data's own geometry; ALBIS remembers the choice for that run.

**Reflections on the image.** The switch in the section's title draws the
reflections XDS integrated (`XDS_ASCII.HKL`) as diamonds: teal for I/σ of 10
and more, blue for 1 to 10, grey below 1. A reflection is recorded over several
frames, as wide as XDS's reflecting range makes it (and wider near the rotation
axis), so with **Frames** on **Auto** every reflection with part of its
intensity on the frame on screen is marked, solid where the frame holds most of
it and fainter over its tails. Every spot on the image then has a marker, even
when its reflection is centred a few frames away. Switch **Auto** off and set
a number to mark only the reflections centred within that many frames instead.
With **Sum** on, the summed frames count together. The line under the controls
counts the reflections centred on the frame on screen by I/σ; the summary in
the section's title adds how many nearby ones are marked too.


Zoomed in, a diamond encloses its spot rather than covering it. **Labels**
chooses when a diamond carries its hkl (with a true minus: 12 4 −26, in the
same box as the ring labels): **Auto**, from about 6×, labels every marked
reflection, faint ones too (a very strong reflection centred a few frames away
is faint by its share and can still be the brightest spot); **All** labels
them at any zoom;
**Off** labels nothing, for a clean picture. Where labels would overlap, the
strong reflections keep theirs. Unless labels are off, the reflection under
the pointer is labelled at any zoom, on the side away from the cursor readout.
The status bar then gives its hkl, I/σ, its share of the frame and the frame it
is centred on, as an entry of its own after the pixel's; the box beside the
mouse adds only its I/σ (see [Cursor readout](#make-the-image-readable)), and
opens on the side with fewer reflections, so it does not cover the neighbours. A click on it pins it: it stays marked, and the line under the
controls gives its I, σ, I/σ, d, the frame it is centred on and the share on
this one. Click elsewhere to let it go. With **Sum** on, the counts and shares
are for all the summed frames and say *in view*.
**Find hkl** takes three indices (`0 0 6`), goes to the
frame of the first observation of that reflection and centres the view on it;
**Next** goes to the next one. The indices are those of `XDS_ASCII.HKL`, so a
symmetry mate is a different reflection.

**Per image** plots values of `INTEGRATE.LP` against the frame: the scale, the
strong, overloaded or unexpected reflections, the reflecting range (σR,
mosaicity) and beam divergence (σB), and, per block of images, the refined
mosaicity, spot and spindle position errors, distance and beam position. The
strong pixels per frame from `COLSPOT.LP` and the background from `INIT.LP` are
there too when the run has them. Choose a second value in the second list to
plot it on its own axis on the right, in its own colour; scale and mosaicity
together show radiation damage well. The plot handles like the ROI plots: the
frames on screen are shaded and marked with the orange line; click to go to a
frame (or use the arrow keys once the plot has focus); drag to pan along the
frames; the wheel or a pinch zooms, Shift-drag zooms into a box, a
double-click shows all frames again, and **↶** goes back to the view before.
The value axis fits the frames on screen. Drag the corner handle to make the
plot taller; the height is remembered. **CSV** saves the values shown, **↓**
the plot as a PNG. Frames XDS could not read are ticked along the bottom.

**Statistics…** opens what `CORRECT.LP` and `IDXREF.LP` report: the totals
(completeness, I/σ, CC½, R-meas, ISa, the anomalous correlation and SigAno,
Wilson B), the same per resolution shell, the lattices that fit the indexed
spots, the files read and missing, and XDS's own warnings. **Show shell limits
as rings** puts the shells' limits on the image as resolution rings, so you can
see where 3.5 Å falls; **Copy table** copies the shell table as tab-separated
text for a spreadsheet.

**Opening another file.** The run stays, and is checked against the new file:
its detector size, pixel size and wavelength, and whether XDS's template
(`collect_01_00001_??????.h5`) names it, its master file or one of its data
files. Since every collection of a session can share all of those, ALBIS also
looks at the pixels: on the run's own data, XDS's strong reflections sit on
bright spots; on another collection's, they sit on background. If everything
fits, nothing changes, and the run is remembered for that file too. If not, the line at the top says why and the run's geometry and
reflections are set aside, since a run from another collection is easy to keep
by mistake; **Use anyway** brings them back for that file. A file that had a
run of its own gets that run back when it is opened again. A run of 3600 frames
beside the first 100 of them only notes the difference.

---

## Get data back out

| You want | Use |
| --- | --- |
| The frames as TIFF or CBF | **File → Convert Dataset…** (`⇧⌘X`) |
| A figure for a slide or a paper | **File → Export Image…** (`⇧⌘E`) |
| An animation of a series | **File → Export Animation…** (`⌘G`) |
| A quick picture of what is on screen | **File → Save As → Full Image / Visible Area / Viewer Window** |
| ROI numbers for analysis | **Export CSV** in the Analysis tab |
| ROI statistics for a spreadsheet or notes | **Copy** in the Analysis tab |
| One ROI plot for a slide | The download button in the plot's header (PNG) |

![The Export Image dialog: Region, Size, Print resolution, Include overlays and Pixel values](images/user-guide/export-image.webp)

**Export Image** writes the frame, or the visible area, as a PNG made for
slides and papers. **Size** enlarges it by 1×, 2×, 4× or 8×, turning each
detector pixel into a sharp square; the default is the smallest size at least
2000 pixels wide. Without that, a small image is enlarged by whichever program
shows it, and looks blurry. Sizes too large for a browser to create are greyed
out. **As on screen** uses the viewer's zoom instead: zoom in, choose
**Visible area** and **As on screen**, and the PNG is what you see, pixel for
pixel of the screen. Non-square
detector pixels are drawn at their true proportions. **Print resolution** (300
dpi by default) is stored in the file, so a layout program gives it the right
printed size; the dialog shows that size. **Include overlays** draws the
resolution rings, found peaks and the ROI as the viewer shows them. **Pixel
values** draws each pixel's value into it, as the viewer does when zoomed in.
It needs the pixel values switched on in the viewer, and a size at which each
pixel is at least as large as the viewer's minimum for them (18 px unless
changed in Settings) — in practice **As on screen** while zoomed in. An option
that cannot be used right now is greyed out; hold the mouse over it to see why.

The quick exports under **Save As** need no dialog. **Full Image** writes one
image pixel per detector pixel: the exact data, for analysis or another
program. **Visible Area** writes what you see, without the interface: at the
viewer's zoom and pixel proportions, each detector pixel a sharp block (zoomed
out below 1×, it keeps one pixel per detector pixel). **Viewer Window** is a
screenshot of the whole window, the image in it as sharp as on screen.

![The Convert Dataset dialog](images/user-guide/convert-dataset.webp)

**Convert Dataset** writes all frames, the current frame, or a range. Exports
are signed integers using the common detector convention: module gaps are `-1`,
bad or saturated pixels are `-2` — or, with **Inpaint** ticked, filled from
their neighbours (see [Fill gaps and defective pixels](#fill-gaps-and-defective-pixels)).
Data that is already floating point, such as an image corrected elsewhere, keeps
its values in a TIFF: it is written as 32-bit floats (64-bit if it was 64-bit),
with the same `-1` and `-2`. A CBF holds whole numbers only, so there it is
rounded, and the dialog says so.

With the **Sum** menu next to the frame number set to more than one frame,
**Convert Dataset** writes what you see: **Current view** is the frames on
screen added up, in one file, and **All frames** or a **Range** is one file
per window, each frame in exactly one file. The dialog says so above the
choices, the file names carry `_sum10` (or `_mean10`), and each file's header
says what it is made of (`sum of 10 frames 121-130`). Inpaint, Flatfield and
the data types apply to the summed image as to a frame. For single frames, set
the menu back to **1 frame**.

<details>
<summary><b>Unsigned data types</b></summary>

For software that needs a particular type, **Data type** writes a TIFF as
**Unsigned 16-bit** or **Unsigned 32-bit** instead (CBF stays signed 32-bit).
Unsigned has no `-1` or `-2`: gaps, bad and saturated pixels all hold the
type's highest value (65535 for 16 bits), the DECTRIS convention for a masked
pixel. A count that does not fit is clipped one below it (65534), never wrapped
around; the dialog warns beforehand when the data can count higher, the export
says afterwards how many pixels were clipped, and each file's header states the
type, the marker and the clipped pixels, with its count cutoff lowered to 65534
so a clipped pixel reads as overloaded. The choice is remembered.

</details>

The files are named so they read back as a series, in ALBIS as in XDS, DIALS
or ALBULA: `<name>[_thr<n>]_<number>`, the number last and 5 digits wide, like
a detector's own images. `<name>` is the source's (`series_190` for
`series_190_master.h5`) unless you give a prefix; a detector with several
thresholds gets one series per threshold (`series_190_thr2_00007.cbf`, template
`series_190_thr2_?????.cbf`). A frame keeps its number: its place in the
dataset, or the number in a source image's name. With **Overwrite existing
files** off and files of that name already there, the whole export takes a new
name (`series_190_2_…`) rather than numbering some files twice. The names the
files will get are shown under **File prefix** as you type it; a name too long
for the dialog is shortened in the middle, so the number stays in sight.

It works for a live source too — the SIMPLON monitor, a JUNGFRAUJOCH preview or
the Remote Stream: choose **Current image** or **All images in the live
history**, the frames ALBIS keeps of what it has shown. They are written to
`live_export` in the data folder unless you choose another, named by series and
image number where the source gives them (`simplon_monitor_s189_00009.cbf`),
with the energy, distance and beam centre the source reported. These are the
preview images: a SIMPLON monitor need not show every frame, and the complete
series is in the detector's files.

<details>
<summary><b>What the exported header keeps</b></summary>

TIFF and CBF exports carry the same header text — CBF in its miniCBF header,
TIFF in the standard `ImageDescription` tag, which `tifffile`, PIL and ImageJ
all show. A TIFF additionally keeps the DECTRIS private tag, which holds the
series id, image number, threshold ids and lost-pixel count that the text has
no place for. The header states, where the source states them: detector model, serial and location,
the acquisition timestamp, pixel size, sensor thickness, exposure time and
period, tau, count cutoff, threshold setting, gain setting, wavelength,
incident energy, detector distance, beam centre, start angle and angle
increment. Three further lines record that ALBIS produced the file, which
source and frame it came from, and the pixel substitutions above — an exported
frame is derived data, and a header that did not say so would read to XDS or
DIALS as raw detector output.

Four kinds of line are deliberately **not** carried over from a source CBF:
`N_excluded_pixels`, `Excluded_pixels`, `Flat_field` and `Trim_file` describe
corrections applied to the raw pixel array, which the export has already
altered, so repeating them would describe an array that no longer exists.
`Image_path` is dropped too — the provenance line records the source file's
name rather than its directory, so that a file you send to a collaborator does
not carry your folder layout.

How much survives depends on the source. HDF5 and DECTRIS TIFF carry the most.
A CBF or EDF source gives what its own header states, which for a PILATUS
miniCBF is nearly all of the list above.

A summed or averaged **TIFF** keeps the instrument facts — detector model,
serial and location, pixel size, sensor thickness, tau, threshold setting,
gain, wavelength, incident energy, detector distance and beam centre — and
states what it is made of (`# Combined: sum of 10 frames 1-10`). The
per-exposure fields are deliberately left out: a sum of ten one-second frames
is not a one-second exposure, its values can exceed the per-frame count cutoff,
and it spans a wedge of rotation rather than one step. The header says so
rather than leaving you to wonder whether they were simply unknown.

A summed or averaged **HDF5** output keeps the source's `/entry/instrument`
detector and beam metadata — description, sensor thickness, `count_time`,
`frame_time`, `saturation_value`, incident wavelength — with their units, plus
the per-threshold channel groups. The pixel mask and any bulk array are not
copied: a summed output has its own masking applied, and the mask describes the
source frames. Geometry you have corrected in ALBIS is written afterwards and
wins over the source's own copy of it.

</details>

**Export Animation** renders a GIF matching the screen exactly — colour map,
contrast, mask and saturation highlighting all apply, and non-square pixels
keep their proportions. Choose the frame range and step, the full image or just
the visible area, a size, and the frame rate. Sizes above 1× (2×, 4×) enlarge
each detector pixel into a sharp block; **As on screen** uses the viewer's
zoom. The default is the largest size up to 1600 pixels on its longer side —
enough for a slide without an outsized file. With the **Sum** menu on, each
frame of the animation is a sum, as on screen: **Use every** gives way to
**Each frame**, showing **Sum of 20 frames**, and the animation goes through
the series 20 frames at a time (1–20, 21–40, …). To change it, close the
dialog and choose another sum. A live summary estimates the file
size before you commit; frame count, region and size are the levers that
control it.

Tick **Pixel values** to write each pixel's value into every frame, read from
that frame. It has the same conditions as in Export Image: pixel values shown
in the viewer, and pixels exported at least as large as the viewer draws them,
so typically **Visible area** with **As on screen** while zoomed in. Labels in
a GIF have a heavier dark outline than on screen, so the digits stay readable
with only two colours to draw them in.

Tick **Include overlays** to draw the resolution rings and the Peak Finder's
peaks into the GIF as well. The option is only available when at least one of them is
switched on in the Analysis tab. Two things are worth knowing:

- The Peak Finder **re-runs on every exported frame**, so the markers belong to
  the frame they sit on rather than to whichever frame was on screen when you
  started. That is the honest result, and it is also the slow one — a long
  series with the Peak Finder on takes noticeably longer to export.
- Overlays are drawn opaque, not translucent as on screen. A GIF has 256
  colours and no alpha channel, so the halos that soften the rings on screen
  become solid; the rings are a little heavier in the file than in the viewer.

---

## Compare two views

**In short:**

1. **File → Duplicate Window** opens the image again, set up the same way.
2. Change one thing in the copy: the frame, the contrast, the colour map.
3. With the **link** control in the header, choose what the two windows
   share as you move around.

**File → New Window** (`⌘N`) opens an empty second viewer. Use it to put two
datasets side by side, or the same dataset at two thresholds.

**File → Duplicate Window** (`⇧⌘N`) opens the *current* image again in a second
window, set up the way this one is: same frame and threshold, colour map,
contrast, zoom and position, mask, resolution rings, Peak Finder and ROI. It is
the quicker way into a side-by-side comparison — duplicate, then change one
thing in the copy.

The duplicate starts **independent**: it does not follow this window unless you
switch the link control on. That is deliberate, since the usual reason to
duplicate a view is to make the two differ. What is not copied is anything the
new window works out for itself — the decoded frame, and the image's position
within a window that may be a different size.

A duplicate cannot be made of a live source (SIMPLON, JUNGFRAUJOCH, or pushed
frames): those frames arrive over a stream this window alone is subscribed to,
and there is no file for a second window to open. The menu entry greys out and
says so.

![The link menu open under the header: Position, Contrast, ROI and Frame](images/user-guide/link-popover.webp)

The **link** control in the header chooses what the windows share: **Position**
(pan and zoom), **Contrast**, **ROI** and **Frame**. Link position to keep both
views on the same feature while you navigate; unlink to look at different
regions with the same contrast.

With **Frame** on, as it is unless you untick it, the linked windows step and
play together: the arrow keys, the slider, **◀** and **▶** in one window move the
others by the same number of frames, and **Play** in one window plays them all.
The gap between the windows when you link them is kept, so frame 10 next to
frame 12 stays two frames apart. To compare the same frame, put both windows on
it first, then switch the link on. A window that loads its frames more slowly skips
some to keep up rather than holding the others back, and **Stop** in any of the
windows stops them all. During playback a window with fewer frames starts again
from its first frame sooner; when stepping, it waits at its last.

---

## Detector geometry

In the **Data** tab, **Detector Geometry** shows the numbers ALBIS calculates
with: detector distance (mm), pixel size X and Y (µm), photon energy (eV), beam
centre (px), and a **geometry file** if one is in use: a DIALS `.expt`, or an
XDS `GXPARM.XDS`, `XPARM.XDS`, `XDS_ASCII.HKL` or `XDS.INP` (the
[XDS Results](#xds-results) section sets one from a run). They drive
the resolution rings, the cursor's **d** readout, the d column of the peak
table, and the geometry a series sum records. ALBIS reads them from the image
metadata: the file header, the HDF5 master file, or the live stream. The
badge says whether they came from the metadata, are incomplete, or are manual.

![The Detector Geometry section: distance, pixel size, photon energy, beam centre and geometry file, from the metadata](images/user-guide/geometry-section.webp)

A value ALBIS needs and the metadata lacks says **Not in the metadata** under
its field, and **Enter manually** next to the status line switches the override
on and takes you to the first of them.

When the metadata is missing a value, or states a wrong one that you cannot fix
at the detector, switch on **Override manually** and type the value in. A
changed field is outlined, and the hint below it shows what the metadata says.
Your values replace the metadata **for every image**, from file to file and
from one session to the next, until you switch the override off. Fields you
leave alone keep following the metadata, so the energy still changes with each
frame, for example. Empty a field to hand it back to the metadata. **Reset to
metadata** discards all your values at once, and a geometry file with them.
Dragging the beam centre on the image is the same as typing it, and switches
the override on. What a geometry file has to contain, and how to make one, is
in the [Power User Guide](POWER_USER_GUIDE.md#geometry-files).

Because the override outlasts the image you set it for, the **Resolution Rings**
section repeats the values in effect in one line, marked *manual* while the
override is on. **Edit** there opens this section.

The **PILATUS 12M at Diamond beamline I23** needs no geometry file. Its 24
module rows sit on a half cylinder around the sample, which a file header cannot
describe, so ALBIS recognises the detector by its serial number (S/N 120-0100)
in CBF and DECTRIS TIFF files and uses the detector's fixed geometry, shown as
*Auto geometry: DLS I23 PILATUS 12M 120-0100*. The distance shows the
sample-to-detector distance along the beam, about 260 mm: the header's
`Detector_distance` (0.010 m at I23) is an offset from the detector's fixed
position, and ALBIS reads it the way DIALS does. An `imported.expt` next to the
data, or one chosen as the geometry file, still takes precedence.

A detector on a **2θ arm**, such as the Eiger at Diamond beamline I19-2, is
placed where its NeXus file says: ALBIS follows the file's chain of detector
transformations (arm angle, distance, module position), as DIALS does. The
resolution rings then follow the tilted detector, the cursor's **d** is right
across the whole image, and the red cross marks where the beam actually meets the
detector. The **Beam centre** and **Distance** fields keep the meaning the file
gives them: the beam centre the detector would have at 2θ = 0, and the distance
along the arm, so changing either moves the tilted detector as a whole. A data
file opened on its own takes this from its collection's `.nxs`. A detector square
to the beam is drawn as before.

For a file that does not describe its detector's arm — a CBF, a TIFF, an older
DECTRIS master — enter the arm under **Detector 2θ (°)**, with **Override
manually** on: the angle, and in the list beside it which way the arm swings on
the image (**+X (right)**, **−X (left)**, **+Y (down)** or **−Y (up)**: the side
where the scattering angles grow). The beam centre and distance then mean the
same as for a NeXus file: the centre at 2θ = 0 and the distance along the arm.
An older DECTRIS master records the angle, which ALBIS shows in the field, but
not the direction; until you choose one the angle is not applied, and the hint
under the field says so. The rings line up as they would for a NeXus file that
describes the same arm.

For a NeXus file that describes its arm, the field shows the file's angle and
the list says **From file**: the file states which way its arm turns. If the
file's angle is wrong, switch on **Override manually** and type the right one;
ALBIS turns the detector about the file's own axis by the difference, and the
hint below the field keeps the file's value.

---

## Flatfield correction

**In short:**

1. Open an image of the beam with no sample in it: the *flat*.
2. In the **Analysis** tab's **Flatfield** section, press **Use current
   image**. Flatfield switches on.
3. Open the images to correct; each is divided by the flat while the switch is
   on.

**Flatfield**, in the **Analysis** tab, divides every image by a *flat*: an
image of the beam taken with no sample in it. The beam's profile, and what is
left of the pixels' differing sensitivity, cancel out, and only the sample
remains — the standard open-beam normalisation in imaging.

- **Use current image** keeps the image on screen as the flat — for instance a
  single image taken just before a scan and shown through the SIMPLON monitor.
  It is saved as a TIFF in the data folder's `flatfields/`, so it can be used
  again and every export divides by the same file. **Choose file…** takes a
  TIFF or CBF instead. For a less noisy flat, average many frames in
  [Combine frames](#combine-frames) into one TIFF; **Use as flat** there takes
  the result.
![The Flatfield section: Use current image, Choose file and the Scale](images/user-guide/flatfield-section.webp)

- **Scale:** **Counts** (the default) keeps the image's own scale — divided by
  the flat, times the flat's mean. **Transmission** gives 0 to 1: 1 means
  nothing was absorbed, 0.3 that 70 % was.
- The flat's own noise ends up in every corrected image: take it with many
  counts per pixel (10 000 counts adds about 1 %). The section shows the flat's
  mean counts per pixel.
- Pixels the flat cannot divide by — masked, zero, overflowing, or below 5 % of
  its mean — have no value; with **Inpainting** on they are filled like the
  gaps, after the correction, from corrected neighbours.
- **What follows it:** the image, the pixel values drawn when zoomed in, the
  histogram and auto contrast, the ROI statistics and line profile, PNG and GIF
  exports, live images as they arrive. The readout under the cursor shows both,
  e.g. "Value 0.437 (measured 1234)".
  The footer shows **Flatfielded**. A flat of another size than the image is
  not applied, and the section says so.
- **Convert Dataset** has a **Flatfield** box, ticked while it is on. TIFF files
  then hold the corrected values as 32-bit floats; CBF holds whole numbers, so
  it takes the Counts scale only. The header names the flat and the scale.

No dark image is subtracted: a photon-counting detector has no dark current.

---

## Fill gaps and defective pixels

**In short:**

1. Open the **Analysis** tab and switch on **Inpainting**.
2. For wide module gaps, choose **Interpolate along edges** as the
   **Method**; tick **Add Poisson noise** if the filled gaps look too smooth.

**Inpainting**, the last section of the **Analysis** tab, fills the gaps
between the detector's modules and its defective pixels from their neighbours,
so an image reads as one picture — useful for imaging, figures and anything
that cannot cope with holes.

ALBIS fills exactly the pixels the detector's mask marks as gaps or defective
(for a PILATUS CBF, the `-1` and `-2` in its data). Each side of a gap is read
as the median of the five nearest pixels, so a small spot at its edge does not
streak across, and where a horizontal and a vertical gap cross, both are used.

| Before | After: Interpolate along edges, with Poisson noise |
| --- | --- |
| <img src="images/user-guide/inpainting-before.webp" alt="A module gap as a black band across the image, zoomed in" width="400"> | <img src="images/user-guide/inpainting-after.webp" alt="The same gap filled from its neighbours, with noise like the pixels around it" width="400"> |

![The Inpainting section, switched on](images/user-guide/inpainting-section.webp)

- **Method** — how the holes are filled:
  - **Interpolate** (the default): straight across the gap, from the pixels on
    either side. Good for scattered defective pixels and narrow gaps; a
    gradient carries straight through.
  - **Interpolate along edges**: the same for small holes, but across a wide
    gap (6 pixels or more) it compares the pixels beyond its two sides, finds
    the slope where they match and fills along it. An edge crossing a module
    gap at an angle carries on through it instead of turning into a blurred
    step, and a wide gap does not fill as stripes. Edges shallower than about
    20° to the gap are filled straight across. The choice for images with
    wide module gaps.
  - **Nearest value**: each pixel takes the value of the nearer side of its
    gap. Sharp and never blurred, but a slanted edge becomes a step. For when
    blur is worse than a step.
  - **Fixed value**: every hole set to one **Value**, for instance the
    background, so the gaps disappear into it. **Background** and
    **Foreground** copy the contrast's current low or high end into the field;
    the value then stays as it is when the contrast changes, so the same
    settings always export the same file.
- **Add Poisson noise**: filled pixels have no noise of their own, so a filled
  gap looks smoother than its surroundings. With this ticked, each filled
  value is taken as the expected count there and replaced by a
  Poisson-distributed one, so the gap is as noisy as the measured pixels
  around it. After flatfield correction the noise is drawn in raw counts and
  corrected again, so it has the size it would have had in the measurement.
  An image of fractions rather than counts, such as a projection normalised
  or corrected by another program, is taken as counts times a factor, which
  ALBIS measures from how much neighbouring pixels differ; the noise is drawn
  in counts and scaled back, so it matches the measured pixels there too. In
  an image with values below zero, such as one with a dark image subtracted,
  the noise is normal, with the spread of the measured pixels.
  The same frame always gets the same noise, in the image and in exports, and
  each frame of a series different noise. The noise is invented, not
  measured: it is off by default, and exported files say it was added.
- **Saturated pixels** fills those too. It is on by default; untick it to keep
  saturated pixels as they are, where they are real signal you want to see.
- **Margin** also fills that many pixels around every flagged one (0–5 px, a
  square: at 1 px the 8 pixels around a dead pixel). The pixels next to a gap
  or a defective pixel are often unreliable too; the fill then starts beyond
  them.
- **What follows it:** the image, the pixel values drawn when zoomed in, the ROI
  statistics and line profile, and the PNG and GIF exports show the filled
  values. The ROI's gap and defective counts stay, marked "filled", so you can
  see how many values were not measured. The readout under the cursor shows
  both, e.g. "Value 0.437 (measured 1234)".
- **Convert Dataset** has an **Inpaint** box, ticked while inpainting is on: the
  TIFF or CBF files then hold the filled values instead of `-1` and `-2`, and
  their header says which pixels were filled, how, and whether noise was
  added. Live images are filled with their source's mask.
- The footer shows **Inpainted** while it is on, so a filled image is not
  mistaken for a measured one. The data itself is never changed.

---

## Combine frames

**In short:**

1. Open the series.
2. In the **Analysis** tab's **Combine Frames** section, choose the frames,
   **Sum**, **Mean** or **Median**, and how many images to make.
3. Press **Start**, and open the result from the section when it is done.

To only look at several frames added together, without writing a file, use
the **Sum** button next to the frame number (see
[Step through the series](#4-step-through-the-series)).

**Combine Frames**, in the **Analysis** tab, reduces many frames to fewer:
**Sum**, **Mean** or **Median**. It answers two questions separately:

- **Which frames:** **All frames** or a **Range** from a start to an end frame,
  and **Use every** N to take only every Nth of them (1, 1+N, 1+2N …).
- **How many images:** **One image** of all of them, or **One image per N
  frames**, each consecutive group of N combined into its own image.

![The Combine Frames section: Frames, Use every, Operation, Result, Apply mask, the output format and path, and Start](images/user-guide/combine-frames.webp)

**Apply mask** keeps masked pixels out of the result. The **?** next to Frames,
Operation and Result explains each choice; hover over it, or click or tap it to
keep the explanation open. A sum of whole counts stays whole counts; mean and
median are written as decimals.

Long runs report progress and can be cancelled. The output path is prefilled,
and the result opens directly from the panel when it finishes. When the result
is a single TIFF, **Use as flat** makes it the [Flatfield](#flatfield-correction)
section's flat — the way to get a low-noise flat from a run of open-beam frames.

There is no normalisation step: dividing every frame by the same reference
before combining gives the same image as dividing the result afterwards, which
is what **Flatfield** does, for any image, with its masking and scales.

---

## Follow a running experiment

**In short**, for a DECTRIS detector:

1. In the **Data** tab, set **Data Source** to **SIMPLON Monitor**.
2. Type the detector's address into **Base URL** and press **Test**.
3. Tick **Enable monitor**. The newest image appears as it arrives.

The **Data** tab's source selector switches between file and live modes.

**Watch folder**, under **Folder** when the source is **File**, polls the folder
and opens the newest matching file as it appears. Switched on, it shows a
filename pattern, the file types to watch and the poll interval. Use this when
another program is writing frames to disk; the section's header then says
**File · watching**.

A live source that needs an address (SIMPLON's **Base URL**, JUNGFRAUJOCH's
**Preview Endpoint**) asks for it in the section's header, and the cursor goes
into the field. Settings that can usually stay at their defaults are under
**Connection options**: SIMPLON's API version and timeout, and the source ID,
topic, channel and poll interval of the streams.

**SIMPLON monitor** reads the live monitor image straight from a DECTRIS
detector. Enter the hostname or IP — `http://` and port 80 are filled in for
you — and press **Test** (or Enter in the address field). On success it names
the detector and serial number, so you can confirm you are pointed at the right
instrument; on failure it tells you which failure it was: unknown host, refused
port, wrong API version, or timeout. Detectors that have answered before are
listed under the field — see [Known detectors](#known-detectors).

![The Data Source section set to SIMPLON Monitor, after a successful Test naming the detector and its serial number](images/user-guide/simplon-test.webp)

**JUNGFRAUJOCH Preview** subscribes to a JUNGFRAUJOCH ZeroMQ preview stream and
draws its indexed and unindexed reflections over the image. Enter `host:port` in
**Preview Endpoint**; `tcp://` is filled in, but there is no default preview
port so the port is required. **Test** checks the port accepts connections —
frames confirm once the preview starts.

**Remote stream** displays frames pushed to ALBIS by your own script through the
Remote Stream API, including any peak overlays the script supplies. See the
[Power User Guide](POWER_USER_GUIDE.md#remote-stream-api) for the endpoints.

While a live source runs, the timeline shows **live**, and a badge shows when you
have scrolled away from the newest frame — one click returns you to it. Pausing
lets you examine a frame without losing the stream.

---

## Pixel masks (beta)

A pixel mask marks the pixels to leave out: the gaps between modules, and
defective pixels. ALBIS applies the one in the data (**Apply mask** in the
Histogram section). Switch on **Settings → Tools → Beta: pixel masks** to
work with masks themselves, in **Data → Pixel Mask**.

The mask is always the open data's own: from an HDF5 file, where DECTRIS
and NeXus files keep it (for a detector with several energy thresholds, the
one for the threshold you are viewing); from the live images; or from the
negative pixel values of a TIFF or CBF image (-1 a gap, others defective). The
section shows where it came from and what it masks: gaps, defective and other
pixels. A mask whose size does not match the image is not applied, and the
section says so.

- **Save as HDF5** and **Save as TIFF** download the mask in use as a 32-bit
  image. Each pixel keeps its reason bits (gap, dead, hot and so on). The file
  is named after where the mask came from and when, for example
  `run_7_pixel_mask_20261023-1708.h5`: the file's name, the detector's address
  for a live view or its serial number for a mask opened from the Detector
  tab, and `_edited` after hand edits.
- **To use a saved mask again**, open its HDF5 file like any data (File →
  Open). ALBIS shows the mask as the image and applies it as that image's own
  mask, ready to edit, save or send to a detector. A TIFF saved here is meant
  for other programs: opened in ALBIS it is only an image.

**Edit on image** opens a toolbar over the image to mask and unmask pixels by
hand. It works on the mask in use, or on a new, empty one if the data has none.

![Editing a mask: a box masked by hand shown in magenta, the Edit mask toolbar over the image, and the Pixel Mask section counting the edits](images/user-guide/mask-edit.webp)

- **Tools:** the pixel brush (**B**, 1 to 15 px), a box (**R**), a polygon
  (**P**: click the corners, then double-click, press Enter or click the first
  corner) and a circle (**C**, dragged from its centre).
- **Mask** and **Unmask** choose what a stroke does; **X** switches, and
  holding **Alt** (⌥ on a Mac) does the other for as long as it is held.
  Unmasking leaves module gaps masked: the detector has no pixels there.
- While editing, a left-button drag edits instead of panning. Hold **Space** to
  pan, scroll to zoom; Shift-drag (contrast) and right-drag (ROI) work as usual.
- Each stroke or shape is one step of **Undo** and **Redo** (⌘Z and ⇧⌘Z, or
  Ctrl+Z and Ctrl+Y). **Done** or **Esc** closes the toolbar.
- Pixels you changed are tinted on the image while editing, magenta where
  masked and green where unmasked; when a mask colour is already magenta or
  green, other colours that stand out are used. The cursor readout says
  *masked by you* or *unmasked by you*.
- A pixel you mask is marked defective (bit 4, value 16), so ALBIS, the saved
  files and a detector treat it like any other defective pixel.

The section then says **Edited** and how many pixels you changed, and the edits
stay in use, on every image of that size, until **Discard edits** goes back to
the data's mask. They are kept only in this window: save the mask or send it to
the detector to keep it. ALBIS asks before closing the window or opening a
detector's mask would lose them.

**Find bad pixels…** looks for defective pixels in the image shown and circles
them on it, hot ones in one colour, dead and cold ones in another:

- **Hot pixels** stand more than the given number of σ above their
  surroundings (8 by default).
- **Dead and cold pixels** reach no more than the given percentage of their
  surroundings (20 % by default); dead ones read zero. Only where the
  surroundings are lit: a dark image has no dead pixels to show.
- **Pixels with value** (off by default) takes every pixel that reads exactly
  the number typed, that number or more, or that number or less, whatever its
  surroundings. Use it for every pixel that counts zero, for the overflow value
  (65535 for a 16-bit image, 4294967295 for a 32-bit one), or for everything
  above or below a cutoff. A pixel it takes is not also reported as hot, dead
  or cold. Negative values in the file, which some formats use as flags, are
  skipped unless the number typed is itself negative.
- "Surroundings" is the 32 × 32 pixel block a pixel sits in: its median, and its
  spread measured robustly, never below the Poisson noise of the counts. Pixels
  already masked are left out.
- The search runs again when a setting or the image changes. **Add to mask**
  adds what was found as an edit (dead 2, cold 4, hot 8, by value 16), which
  **Discard edits** takes back.
- It works best on a flat-field or dark image. In a diffraction image a sharp
  reflection one pixel wide looks just like a hot pixel.

With detector control on, **Send to detector…** in this section replaces a
detector's mask with the one in use: the detector connected on the Detector
tab, or, if none is, the one the SIMPLON monitor shows. ALBIS first reads the
detector's mask again and asks, saying how many pixels become masked,
unmasked, or masked for another reason. It sends nothing while the detector is
busy, nor a mask of another size.

With detector control also on, the [Detector tab](#test-a-detector-beta) has
a **Pixel Mask** section while a detector is connected, for the detector
itself:

- **Open in ALBIS** saves the detector's mask as an HDF5 file in the data
  folder's `masks/`, named after its serial number and the time, and opens it
  like any data. Edit it in Data → Pixel Mask and send it back from there; the
  file stays as a record of what the detector had. Images from the detector
  carry its mask anyway, so this is for when none are open.
- **Clear…** unmasks everything on the detector except its module gaps,
  where it has no pixels: SIMPLON has no way to delete a mask, so ALBIS sends
  one that masks only the gaps. It asks first, saying how many pixels are
  unmasked, and keeps a backup like Send.
- Before Send or Clear, ALBIS saves the detector's current mask as a TIFF in the
  data folder's `masks/backups/`, named after the detector's serial number and
  the time. **Restore** sends the last one back. After sending, ALBIS reads the
  mask back from the detector. The Activity list then says whether the detector
  holds exactly what was sent.

The detector applies a new mask to the images it takes from then on. Images
already written keep the mask they were taken with. A live view of the
detector shows the new mask at once after Send, Clear or Restore, and fetches
the detector's mask again with every new series, so a mask changed by other
software shows from the next series on. Edits of that live view's old mask are
dropped after Clear or Restore, after asking.

---

## Test a detector (beta)

The **Detector** tab is a quick way to check a DECTRIS detector: connect, take a
test series and watch it live, without writing code. It works with any detector
that speaks SIMPLON 1.6 or later, from an EIGER1 to a PILATUS4; ALBIS reads the
detector's API version when it connects. It is a convenience for first tests, not a
replacement for an instrument control system or scripted acquisition.

**Good for:** a first image after installing or moving a detector, checking that
it responds and what it is set to, demonstrations and training, and learning the
SIMPLON API: every setting's **?** names its key (for example
`detector/config/count_time`), the name to use when you later script it.

**Not meant for:** experiments run by an instrument control system (the tab can be
used alongside one, and flags changes it makes, but does not coordinate with
it), scans or synchronisation with motors, sequences of series, unattended
operation, or an ALBIS shared with others: anyone who can open ALBIS can use the
tab while it is switched on.

It is off by default. Switch it on under **Settings → Tools → Beta: detector
control**; while it is off, ALBIS cannot drive a detector at all. Then enter the
detector's address and press **Connect** (or pick it from the
[known detectors](#known-detectors)). Every field is built from what the
detector reports, so limits and choices are that detector's own (where it
reports no unit, ALBIS adds the one from the SIMPLON reference):

![The Detector tab connected to a simulated EIGER2 4M: Acquire, Single image and Live, the temperature, humidity and high voltage, and the Acquisition and Data output sections](images/user-guide/detector-tab.webp)

- **The main button** offers the one sensible next step: **Initialize** after
  power-up (up to two minutes), **Acquire** when ready. Beside it, **Single
  image** takes one image now (1 s) and **Live** takes images at 10 Hz, shown
  live, until **Stop** or for at most 10 hours (for aligning; it saves
  nothing). Both put the series settings back afterwards. While anything runs,
  **Stop** takes their place, so the buttons never move.
- **⚙** at the end of the row opens their settings under the buttons: Single
  image's exposure, Live's rate, and **Show images in ALBIS**, which shows the
  series in the viewer as it is taken (a preview of the newest image, not every
  frame). The defaults suit most uses, so the row starts folded; the buttons'
  tooltips say what they will do.
- **Under the buttons**, one line at a time: in amber, what would make the
  series fail; its progress while it runs; and after it the result, with
  **Open in ALBIS**, which copies the series from the detector into ALBIS's
  data folder and opens the full data. A stopped series says when it stopped.
  Questions such as "Acquire anyway?" appear there too.
- **The section headers sum up what is inside:** Acquisition the next series
  and about how much it writes ("20 images · 20 s · ≈ 22 MB", estimated with
  the detector's compression, about 4× for bslz4), Data output the free storage
  on the detector.
- **Acquisition** holds the series, timing, energy and thresholds; the switch
  beside each threshold, and the one for **Difference**, chooses which images
  the detector delivers. A value outside the detector's
  range is refused before it is sent, and when the detector refuses one, it
  says why. In the **enable** trigger modes each trigger takes one image (ALBIS
  sets images per trigger to 1 for you): with **Internal, enable** you set each
  image's exposure next to **Trigger**; with **External, enable** the length of
  the trigger signal sets it.
- **Data output** switches the file writer, stream and monitor, each with its
  main settings (the file writer's name pattern, with the next file's name
  under it). **Files on the detector** lists them for download, with **Delete
  all files**, and each output's **More settings** holds the rest of its
  settings and its commands: compression and **Initialize file writer**,
  **Reset stream**, **Clear buffer** and **Initialize monitor**. Both stay
  closed until you open them. A command runs when you click it, with a spinner
  on its button and "Done", or why it failed, beside it. Initialize resets the
  output for every program using it. **Delete all files** takes a second click
  on the same button within a few seconds: it cannot be undone.
- **Commands** sends the detector's commands by hand, each with a **?** that
  says what it does: **Arm**, **Trigger**, **Disarm** and **Cancel series** for
  a series, **Re-read settings** and **Re-initialize** for the detector.
- **Advanced** holds the detector's other documented settings, in closed groups
  with a filter, each setting with a **?**; the goniometer's start and
  increment share a row per axis.
- **Activity**, at the bottom, logs what the tab sent and what the detector
  answered, and flags changes another program made.

To try it without a detector, `python test_scripts/fake_simplon_dcu.py` runs a
simulated one at `http://127.0.0.1:8100` (`--thresholds 4` for a
PILATUS4-like detector).

### Known detectors

Every detector that answers — a Connect in the Detector tab, a Test or a started
SIMPLON monitor in the Data tab — is remembered with its address, model and
serial number. Both address fields offer the same list: it opens when you click
into the field, with **▾**, or with **↓**, and typing narrows it by name,
address, model or serial. Pick a row to connect (Detector tab) or test (Data
tab).

- **☆ Keep** a detector to have it stay at the top of the list; the others are
  the last eight used. The ☆ beside a connected detector's name does the same.
- **✎ Rename** gives it a name of your own ("Lab 2 – P4"); without one it is
  listed by its model.
- **× Remove** takes it off the list.

A detector is recognised by its serial number: found at a new address, its
entry moves there instead of appearing twice; a different detector at a known
address takes that entry over, without the old name.

The list is kept by ALBIS on the computer it runs on, not in the browser: it is
the same in every browser, survives upgrades, and on a shared ALBIS server
everyone sees the same list. To move it, or to share one list between several
installations, see `known_detectors_file` in the
[Power User Guide](POWER_USER_GUIDE.md#settings-reference). Lists kept in the
browser by earlier versions are taken over the first time.

---

## Show only the tools you use

The **Analysis** tab holds tools for different kinds of work: **Resolution
Rings** and **Peak Finder** for diffraction, **Flatfield** and **Inpainting**
for imaging, **Combine Frames** for processing, and the
[Min/Max Finder](#minmax-finder) for any kind of work (**General**).
**Settings → Tools** chooses
which of them the tab shows; **Statistics and ROI** is always there.

![Settings, Tools tab: a box for each tool, the Diffraction, Imaging and Everything buttons, and the two beta switches](images/user-guide/settings-tools.webp)

- **Diffraction**, **Imaging** and **Everything** set the boxes in one click;
  each box can still be changed on its own. Inpainting and Combine Frames stay
  in both, because diffraction fills module gaps and both sum frames.
- **A hidden tool is switched off.** A flatfield or an overlay acting with its
  section out of sight would change every image with nothing to say why.
- While any tool is hidden, the bottom of the Analysis tab says how many, with
  **Customise…** to bring them back. The command palette has it too
  (**Analysis: Customise…**), and a hidden tool's commands leave the palette
  with it.
- The same page switches the **Detector** tab (beta) and
  [pixel masks](#pixel-masks-beta) (beta) on and off.

The choice is stored in the config file as `ui.hidden_tools`, so a facility can
ship ALBIS set up for one kind of station (see the
[Power User Guide](POWER_USER_GUIDE.md)).

---

## Light or dark

**Settings → Viewer → Appearance** chooses the colours of the interface:

![The ALBIS window in the light theme: white header, side panel and timeline around the dark-grey image area](images/user-guide/light-theme.webp)

- **Dark**, the default.
- **Light**: light panels, menus and dialogs, for a bright room or a projector.
- **System**: follows your computer's light or dark setting, and switches with
  it while ALBIS is open.

The choice shows as soon as you pick it, and **Save** keeps it (**Cancel**
puts back the one you had). The start screen, **Help → About** and
**Help → Documentation** follow it too. Once an image is open, the area around
it is dark grey in both: a bright surround makes the eye adapt to it, and faint
signal in a frame loses contrast. The image itself, the colour map and the
overlays on it look the same in either.

The choice belongs to the browser, like the side panel's width, not to the
config file: when several people open one ALBIS server, each keeps their own.

---

## Work from another machine

ALBIS runs a local server, so the browser does not have to be on the machine
holding the data. Point a browser at the ALBIS URL and it works as it does
locally, with two differences worth knowing:

- Frames are compressed on the wire for non-local clients, so a remote session
  moves far less data. Nothing changes for a browser on the same machine, where
  the transfer was already instant.
- The frame cache matters more. Revisiting a frame you have already seen costs
  no transfer at all, so raising **Settings → Viewer → Frame cache** helps most
  over a slow link.

To look at a file from your own computer, drag it onto the image: ALBIS uploads
a copy into the server's data folder and opens it. On the machine that runs ALBIS, dropping is
switched off, since **File → Open…** reads the file where it is without copying
it.

Serving other machines needs **Settings → Connection → Allow external
connections**, and behind a reverse proxy you also need to add the proxy's
hostname to **Allowed hosts**. Both are covered in the
[Power User Guide](POWER_USER_GUIDE.md#reverse-proxies-and-remote-access).

ALBIS has no authentication. Treat a shared instance as visible to everyone who
can reach the port.

---

## Keyboard shortcuts

Shown with the macOS modifier. On Windows and Linux use `Ctrl` where `⌘`
appears and `Alt` where `⌥` appears.

| Shortcut | Action |
| --- | --- |
| `⌘K` | Command palette — reaches everything below by name |
| `⌘O` / `⌘W` / `⌘N` | Open… / Close file / New window |
| `←` `→` | Previous / next frame (with Sum on: the next window) |
| `↑` `↓` | Back / forward by **Step**; with several thresholds, previous / next threshold |
| `Tab` | Play / pause, while the image has focus |
| `[` `]` | Fewer / more frames shown as one (Sum) |
| Arrows / `Page Up` `Page Down` on the zoom slider | Zoom by about a fifth / double or halve |
| `⌘S` / `⇧⌘S` / `⌥⌘S` | Save full image / visible area / viewer window |
| `⇧⌘E` / `⌘G` / `⇧⌘X` | Export image… / Export animation… / Convert dataset… |
| `⌘,` | Preferences… |
| `F` / `F1` | Full screen / this documentation |
| Hold `Z` | Magnifier at the mouse (wheel: magnification, `⇧` + wheel: size) |

The command palette is the fastest route to anything you do not have a shortcut
for, including switching panel tabs and stepping thresholds. Opened without
typing, it shows the last five commands you ran from it under **Recent**, then
the rest grouped under **File**, **View**, **Panel** and the other headings;
type to search all of them by name, keyword or shortcut.

![The command palette: a search field over a list of commands with their shortcuts](images/user-guide/command-palette.webp)

---

## Quit ALBIS

ALBIS runs as a small server in the background; the browser tab is only its
window. Closing the tab leaves the server running, holding its memory and, on
Windows, the files it opened (they cannot be moved or deleted meanwhile).

- **File → Quit ALBIS** (or **ALBIS: Quit** in the command palette) stops it.
  It asks first only if a conversion, an export, a series sum or a live watch
  is still running; the tab then says ALBIS has stopped. On macOS, **Quit** in
  the Dock menu does the same.
- **It stops by itself** 15 minutes after the last ALBIS tab was closed, unless
  a conversion or a series sum is still writing its files. A tab left open in
  the background keeps it running, however long. On macOS, ALBIS then also
  leaves the Dock and the menu bar. Change the time, or
  switch this off, with `launcher.idle_shutdown_min` in the
  [Power User Guide](POWER_USER_GUIDE.md#settings-reference).

Both apply to ALBIS started on your own computer. A shared ALBIS server, or the
Docker image, is never stopped from a browser and never stops on its own.

---

## Update ALBIS

When the interface starts, ALBIS asks GitHub whether a newer release exists and
tells you if one does. The dialog names the one file that matches how your copy
was installed — the AppImage, the Windows installer or portable archive, or the
macOS disk image for your processor — so you do not have to pick it out of the
release page. Running in Docker or from a source checkout, it shows the command
to run instead, with a button to copy it. **Help → Check for Updates** asks at
any time.

**Download Update** fetches that file and compares it against the checksum the
release published for it. A file that does not match is deleted rather than
handed over. One that matches is shown with its SHA-256, where it was saved, and
a **Show in Folder** button. Nothing is downloaded until you click.

Then install it as you installed ALBIS:

- **macOS, and the Windows portable archive:** an app that is running cannot be
  replaced, so the verified download gets **Quit and Open Disk Image** (macOS)
  or **Quit and Show in Explorer** (Windows portable). It quits ALBIS and opens
  the disk image or selects the archive; drag ALBIS to Applications, or extract
  the archive over your ALBIS folder, then start ALBIS again. If something is
  still running, ALBIS asks first, as **File → Quit ALBIS** does.
- **Linux AppImage and Windows installer:** apply the download yourself from
  its folder, or, if **Settings → Connection → Install updates from ALBIS** is
  on (it is off unless someone turned it on), use **Install Update**. It
  replaces the AppImage you are running, or runs the installer, and ALBIS
  closes; start it again. It will not install an update it could not verify,
  or while a live watch, series sum or export is running.

On Windows, a new installer can make SmartScreen show a blue "Windows protected
your PC" screen even though it is signed: SmartScreen also wants a file it has
seen often, and a new release is not. If the file came from ALBIS's releases
page or from **Download Update**, choose **More info**, then **Run anyway**.

To stop the check, uncheck **Settings → Connection → Check for updates on
startup**, or tick **Don't check for updates at startup** in the notice. On a
server several people use, that stops it for all of them. Where the environment
sets it (`ALBIS_UI_AUTO_CHECK_UPDATES`), the notice does not offer the box. **Settings →
Connection** can also switch off downloading, leaving the dialog with the link
only.

---

## What ALBIS sends over the network

Almost nothing, and nothing about you. ALBIS has no telemetry and no analytics.
Your images, file paths and the datasets you browse are read from disk and sent
to your own browser; they are never uploaded anywhere.

The one request ALBIS makes on its own is the update check above, which carries
the version you are running and nothing else. Offline or firewalled, it fails
quietly and everything else keeps working; switched off, ALBIS makes no request
of its own accord at all. Live sources only ever connect to the address you
typed — the SIMPLON monitor or JUNGFRAUJOCH endpoint. ALBIS does not look for
detectors by itself.

[Network Behaviour and Privacy](NETWORK_AND_PRIVACY.md) has the exact
requests, for your IT group.

---

## When something looks wrong

**The viewer says OFFLINE.** The backend has not finished starting, or has
stopped. Wait a moment, then restart the launcher.

**No image appears.** Check the selected dataset and threshold in the Data tab —
an HDF5 file often holds several datasets and only some are images.

**A file will not open.** ALBIS names the reason. The usual cause is a file the
filewriter has not finished writing; retrying once it is complete normally
works.

**Everything fails with 403 and a message about allowed hosts.** You are
reaching ALBIS under a name it does not answer to, which happens behind a
reverse proxy. Add the proxy's hostname to **Settings → Connection → Allowed
hosts**.

**Your settings appear to have reset.** ALBIS could not read its configuration
file and started on defaults rather than refusing to start. The log says which
file and why; saving from the Settings dialog replaces it.

**Overlays look stale during playback.** Pause and re-enable the overlay tool
once.

**Statistics look wrong near a module gap.** Check the gap and defective pixel
counts in the ROI census, and turn on **Apply mask**.

**ALBIS asks you to reload.** The server was upgraded or restarted on a
different build while this tab stayed open, so the page is running older code
than the server it is talking to. Reload and the warning goes away.

For anything else, **Help → View Backend Log** shows what the server is doing,
and the log can be downloaded from there to attach to an issue. **Help → About**
names the exact build you are running, and **Copy build info** there copies it
to the clipboard — quote that in a report, because a version number alone cannot
distinguish two builds of the same release. When an update is available or the
page needs a reload, **Versions** appears in the bottom right as well.

---

## Glossary

**Auto contrast** — ALBIS choosing **BG** and **FG** for each image from its
values, so it is readable without adjusting anything. The **Auto** button
under the histogram switches it on and off.

**Beam centre** — the pixel the direct X-ray beam would hit if nothing
stopped it. Resolution rings are centred on it.

**BG, FG** — background and foreground: the values drawn in the colour map's
first and last colour. Everything below BG looks like BG, everything above FG
like FG.

**CBF, TIFF, EDF** — file formats that hold one image each. A numbered set of
them (`scan_00001.cbf`, `scan_00002.cbf`, …) is a **series**.

**d, d-spacing, resolution** — the distance between planes in the crystal that
a reflection comes from, in ångström (Å). Smaller d is higher resolution and
lies further from the beam centre. ALBIS works it out from the
[detector geometry](#detector-geometry).

**Defective pixel** — a pixel that does not count properly: dead, cold, hot or
noisy. The detector's **pixel mask** lists them.

**Flat, flatfield** — an image of the beam with no sample in it; dividing by it
evens out the beam and the pixels. See [Flatfield correction](#flatfield-correction).

**Frame** — one image of a series.

**Gap, module gap** — the strips between a detector's modules, where there are
no pixels. ALBIS draws them in a colour of their own, black in most colour
maps.

**HDF5, master file** — the format DECTRIS detectors write a series in: a
`_master.h5` file with the metadata, and `_data_*.h5` files with the images.
Open the master file.

**Inpainting** — filling gaps and defective pixels from their neighbours. See
[Fill gaps and defective pixels](#fill-gaps-and-defective-pixels).

**Pixel mask** — for each pixel, whether to leave it out and why: a gap,
defective, and so on. See [Pixel masks](#pixel-masks-beta).

**Reflection, peak, spot** — a bright spot where X-rays diffracted by a crystal
hit the detector.

**ROI** — region of interest: a line, box, circle or ring you draw on the
image to measure the pixels inside it. See [Measure a region](#measure-a-region).

**Saturated pixel** — a pixel that reached the highest count it can measure,
so its value is a floor, not a measurement.

**SIMPLON** — the interface a DECTRIS detector is controlled and read through
over the network. ALBIS uses it to show a detector's newest image and, in the
**Detector** tab, to run it.

**Threshold** — the photon energy below which a photon-counting detector does
not count a photon. A detector with several thresholds records an image for
each; the **Threshold** selector in the timeline switches between them.
