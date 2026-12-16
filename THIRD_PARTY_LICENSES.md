# Third-Party Licenses & Bundled Components

DataFoundry is licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0)** (see [LICENSE](LICENSE)).

The DataFoundry repository vendors and bundles certain open-source tools, client libraries, and pre-built frontend applications to ensure standalone, reliable, and reproducible deployment without relying on volatile external CDNs. These third-party components retain their original licenses as summarized below.

---

## 1. First-Party Components in `modules/common/public/vendor/`

### Twine-Vis (`modules/common/public/vendor/twine-vis/`)
- **Author**: Eindhoven University of Technology / DataFoundry
- **License**: GNU Affero General Public License v3.0 (AGPL-3.0) — same license as DataFoundry
- **Notes**: Narrative survey analysis visualizer integrated directly with DataFoundry's survey export (`window.narrativeSurveyDataJson`).

---

## 2. Vendored Third-Party Tools (`modules/common/public/vendor/`)

### Starboard Notebook (`modules/common/public/vendor/starboard/`)
- **Upstream Project**: [Starboard Notebook](https://github.com/gzuidhof/starboard-notebook)
- **License**: Mozilla Public License 2.0 ([MPL-2.0](https://www.mozilla.org/MPL/2.0/))
- **Notes**: Includes self-contained Pyodide and Monaco Editor components for in-browser Python and JavaScript data analysis notebooks.

### ViperIDE (`modules/common/public/vendor/viper-ide/`)
- **Upstream Project**: [ViperIDE](https://github.com/vshymanskyy/ViperIDE)
- **License**: MIT License
- **Notes**: In-browser MicroPython IDE for ESP32 and other microcontrollers. Includes DataFoundry-specific course templates (*Making Sense of Sensors*, *Secrets (MSOS)*, *Data-enabled Design*) and tour anchors. Required runtime assets include `assets/tools_vfs.tar.gz` and `assets/vm_vfs.tar.gz`.

### ESP Web Tools & MicroPython Firmware (`modules/common/public/vendor/esp-web-tools/`)
- **Upstream Projects**:
  - [ESP Web Tools](https://github.com/esphome/esp-web-tools) — Apache License 2.0
  - [MicroPython](https://github.com/micropython/micropython) — MIT License
- **Notes**: Pre-compiled MicroPython firmware binaries (`ESP32_GENERIC*.bin`) specifically tested and pinned for hardware flashing and secure SSL connectivity.

### RAWGraphs (`modules/common/public/vendor/rawgraphs/`)
- **Upstream Project**: [RAWGraphs](https://github.com/rawgraphs/rawgraphs-app)
- **License**: Apache License 2.0
- **Notes**: Client-side data visualization tool embedded for dataset visual inspection and export.

### Twine (`modules/common/public/vendor/twine/`)
- **Upstream Project**: [Twine](https://github.com/klembot/twinejs)
- **License**: GNU General Public License v3.0 (GPL-3.0)
- **Notes**: Narrative survey authoring tool integrated with DataFoundry's project data store via local storage bridge.

### Sensor Logger (`modules/common/public/vendor/sensor-logger/`)
- **Purpose**: Mobile sensor data logging documentation and configuration assets.

---

## 3. Unmanaged Java Libraries (`modules/common/lib/`)

- **oocsi-client.jar** (`modules/common/lib/oocsi-client.jar`):
  - **Project**: [OOCSI Client](https://github.com/iddi/oocsi)
  - **License**: MIT License
- **jpx-1.4.0.jar** (`modules/common/lib/jpx-1.4.0.jar`):
  - **Project**: [JPX (Java GPX library)](https://github.com/jenetics/jpx)
  - **License**: Apache License 2.0

---

## 4. Bundled Frontend Libraries (`modules/common/public/javascripts/`)

- **Mediabunny** (`mediabunny.js`, `mediabunny-mp3-encoder.js`): Mozilla Public License 2.0 (MPL-2.0)
- **p5.js** / **p5.sound.js** (`p5.min.js`, `p5.sound.min.js`, `p5.dom.min.js`): GNU Lesser General Public License v2.1 (LGPL-2.1)
- **Pele** (`pele.min.js`): MIT License
- **jQuery** (`jquery.min.js`): MIT License
- **jquery-csv** (`jquery.csv.min.js`): MIT License
- **DataTables** (`datatables.min.js`): MIT License
- **HTMX** (`htmx.min.js`): BSD Zero Clause License (0BSD)
- **hyperscript** (`hyperscript.min.js`): BSD 2-Clause License
- **MaterializeCSS** (`materialize.min.js`): MIT License
- **Vega** (`vega.min.js`, `vega_5.min.js`): BSD 3-Clause License
- **docx** (`docx.iife.min.js`): MIT License
- **Marked** (`marked.min.js`): MIT License
- **CodeFlask** (`codeflask.min.js`): MIT License
- **PrismJS** (`prism.js`): MIT License
- **PapaParse** (`papaparse.min.js`): MIT License
- **Driver.js** (`driver.js`): MIT License
- **Chartist** (`chartist.min.js`): MIT License / WTFPL
- **chartist-plugin-legend** (`chartist-plugin-legend.js`): ISC License
- **hark** (`hark.bundle.js`, repository only for legacy compatibility; excluded from Zenodo release archives): MIT License
- **QRCode.js** (`qrcode.min.js`): MIT License
- **OOCSI Web** (`oocsi-web.js`, `oocsi-web.min.js`): MIT License

---

## 5. Bundled Frontend Stylesheets (`modules/common/public/stylesheets/`)

- **Blades CSS** (`modules/common/public/stylesheets/blades/blades.min.css`, `@sveti/blades` v3.1.4; fork of Pico CSS): MIT License — [open-sveti/blades](https://github.com/open-sveti/blades)
- **Pico CSS** (`pico.css`, `pico.min.css`, `modules/common/public/stylesheets/picoCSS/`, v2.0.6): MIT License — [picocss.com](https://picocss.com)

---

## 6. Documentation Theme (`documentation/`)

- **Just the Docs** (`documentation/LICENSE`): MIT License
