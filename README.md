# ALBIS (**AL**BULA-style **B**rowser-based **I**mage viewer for **S**ynchrotron detectors and more)

[![CI](https://github.com/SaschaAndresGrimm/ALBIS/actions/workflows/ci.yml/badge.svg)](https://github.com/SaschaAndresGrimm/ALBIS/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Latest release](https://img.shields.io/github/v/release/SaschaAndresGrimm/ALBIS)](https://github.com/SaschaAndresGrimm/ALBIS/releases)
[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.22046648.svg)](https://doi.org/10.5281/zenodo.22046648)

![ALBIS showing a diffraction image of an insulin crystal with resolution rings, found peaks circled, a circular ROI on the beam centre and its radial profile](frontend/resources/albis.png)

ALBIS is a free, open-source viewer for DECTRIS detector data, in the style of ALBULA. It opens HDF5 stacks, TIFF, CBF, EDF and MYTHEN acquisitions, follows a running experiment live, and runs on your own computer or on the machine that holds the data, viewed from a browser elsewhere.

It supports SELUN, EIGER(2), PILATUS(4), MYTHEN(2), POLLUX and JUNGFRAU (including rectangular "strixel" pixels), and the electron-microscopy detectors ARINA, SINGLA, QUADRO and ELA.

## Highlights

- **Every DECTRIS layout:** filewriter1 and filewriter2 HDF5 and NeXus (`.h5`, `.hdf5`, `.nxs`) with multi-threshold data, numbered `.tif`/`.tiff`, `.cbf`/`.cbf.gz` and `.edf` series, and MYTHEN(2) acquisitions (`.cfg`) as one channel-vs-frame map.
- **Live data:** the SIMPLON monitor, JUNGFRAUJOCH Preview with its reflections, the Remote Stream API for external producers, and series that are still being written.
- **True detector geometry:** resolution rings from the metadata or a DIALS geometry file, for multi-panel and tilted detectors and non-square pixels.
- **Every pixel readable:** zoom in and each pixel shows its value, with gap, defective and saturated pixels marked.
- **Analysis:** ROIs (line, box, circle, annulus) with statistics and plots, spot finding, pixel masks, and sum, average or median over a series.
- **Side-by-side comparison** with linked position, contrast and ROI.
- **Honest exports:** sharp PNG figures, animated GIFs, and TIFF or CBF that keep the source metadata.
- **Easy to approve:** no telemetry, signed releases and verified updates. Interface in 13 languages.

## Install

No Python needed. Download the file for your system from the [Releases](https://github.com/SaschaAndresGrimm/ALBIS/releases) page:

| System | Download | Needs |
| --- | --- | --- |
| macOS, Apple Silicon | `ALBIS-macos-arm64-…dmg` (or `.zip`, portable) | macOS 14+ |
| macOS, Intel | `ALBIS-macos-x64-…dmg` (or `.zip`, portable) | macOS 15+ |
| Windows x64 | `ALBIS-Setup-windows-x64-…exe` (or `.zip`, portable) | Windows 10 or 11 |
| Linux x86_64 / aarch64 | `ALBIS-<version>-<arch>.AppImage`, or the `…-appimage-bundle.tar.gz` with a menu-entry installer | glibc 2.28+, FUSE 2 |
| Linux, no FUSE | `ALBIS-linux-<arch>-…tar.xz` (portable folder, can be shared by all users) | glibc 2.28+ |

- **macOS:** open the `.dmg` and drag ALBIS into `Applications`. The builds are signed and notarized.
- **Windows:** run the installer. If a blue "Windows protected your PC" screen appears, click **More info → Run anyway**; the [Windows signing notes](docs/WINDOWS_SIGNING.md) explain why.
- **Linux:** `chmod +x ALBIS-*.AppImage` and start it, or run the bundled `install_linux_appimage.sh`.

The Linux builds require `glibc 2.28+`: RHEL/Rocky/AlmaLinux 8 and 9, Ubuntu 20.04+, Debian 10+, Fedora 29+. Every release is started on Rocky Linux 8 and 9 and Ubuntu 22.04 and 24.04, on both architectures, before it is published. Older systems can use the Docker images (`linux/amd64`, `linux/arm64`), which are meant for local and trusted lab networks, not the public internet. Docker and running from source are covered in the [Power User Guide](docs/POWER_USER_GUIDE.md).

**Verifying a download.** Each release has a `SHA256SUMS.txt` signed with the ALBIS release key, [`SIGNING_KEY.asc`](SIGNING_KEY.asc), fingerprint `F96C C112 D6B4 9230 3C8D  1324 F282 F53D 4BBB 5E98`:

```bash
gpg --import SIGNING_KEY.asc
gpg --verify SHA256SUMS.txt.sig SHA256SUMS.txt
sha256sum --check --ignore-missing SHA256SUMS.txt
```

**Help → Check for Updates** does the same checks for you.

## First steps

Open a file with **File → Open** (`⌘O` / `Ctrl+O`) and step through frames with `←`/`→`. `⌘K` / `Ctrl+K` finds any command by name, and **F1** opens the built-in help. The [User Guide](docs/USER_GUIDE.md) starts with a ten-minute tour using example data, then covers each task: contrast, ROIs, resolution rings, live sources, exports and keyboard shortcuts.

## Documentation

| For | Read |
| --- | --- |
| Using ALBIS | [User Guide](docs/USER_GUIDE.md) · [Changelog](CHANGELOG.md) |
| Running it for others | [Power User Guide](docs/POWER_USER_GUIDE.md) (configuration, Docker, remote access, the APIs) · [Network and Privacy](docs/NETWORK_AND_PRIVACY.md) · [Compatibility Policy](docs/COMPATIBILITY.md) · [Security](SECURITY.md) |
| Changing it | [Contributing](CONTRIBUTING.md) · [Developer Guide](docs/DEVELOPER_GUIDE.md) · [Packaging and Builds](docs/PACKAGING.md) |
| The project | [Support](SUPPORT.md) · [Governance](GOVERNANCE.md) · [Code of Conduct](CODE_OF_CONDUCT.md) |

## Privacy

ALBIS collects no telemetry and sends no usage data, file names or image data anywhere. The only request it makes unasked is a version check against GitHub, which you can switch off; [Network Behaviour and Privacy](docs/NETWORK_AND_PRIVACY.md) lists exactly what is sent.

## Citing ALBIS

If ALBIS contributed to work you publish, please cite it: the **Cite this repository** button on GitHub (from [`CITATION.cff`](CITATION.cff)) gives APA and BibTeX. Every release is archived on Zenodo. The concept DOI [10.5281/zenodo.22046648](https://doi.org/10.5281/zenodo.22046648) always points to the newest version, and each release also has a DOI of its own. **Help → About** shows which build you are running.

## Acknowledgements and Contributions

This project stands on the shoulders of a giant: ALBULA. Thanks to Volker Pilipp for creating such an intuitive image viewer, which set the benchmark.

Thanks also go to Tilman Donath, Nicolas Pilet, Hans Gildenast, and Matthias Meffert for testing, breaking, and giving useful feedback for improvements; to Carlo Amato for beta testing ALBIS in imaging use cases, suggesting features, and reporting bugs; and to Lyan Weibel for the splash screen artwork.

Finally, big thanks to DECTRIS for promoting the use of AI tools and financing the tokens.
