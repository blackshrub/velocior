# Brand guide

**Name.** velocior, Latin for "faster", pronounced veh-LOH-see-or. Always in lower case, also at the start of a sentence.

**Logo.** The word velocior, whose first letter is the face of a fox. The word is drawn and not set in a typeface: use the files in [`files`](files). The fox
appears only in the logo and in the icon. In plain text the icon is `:>`.

## Colours

| Role | Light | Dark |
| --- | --- | --- |
| Background | `#ffffff`, areas `#f7f6fa` | `#120f24` |
| Text | `#1c1936`, secondary `#56516f` | `#f4f2fa`, secondary `#b3aecb` |
| velocior in charts, primary action | `#ea6a2c` | `#ee7434` |
| Other systems in charts | `#8f89ab` | `#6f6a8c` |
| Lines | `#e3e0ea` | `#ffffff24` |

Orange always stands for velocior or for the primary action. A status is never shown by colour alone.

## Typeface

Public Sans, 700 for headings and 400 for text ([SIL Open Font License](https://github.com/uswds/public-sans)).

## Language

Public texts are formal, precise and short. A heading describes the content of its section. Every number has a unit, the conditions of its measurement and a
source. Where another system is better, the text says so. A feature is described as available only if a test in this repository verifies it.

## Features

A feature has a name of one to three words, one line and one small picture that shows the result of its test. Names and lines are written in
[docs/FEATURES.md](../docs/FEATURES.md) only: the pictures and the website read them from there. A name has to be understood by somebody who sees it for the first time.

## Charts

Bars start at zero, the values are written next to them, and all systems of a test are shown. The small pictures of the
features compare velocior with Kafka. A chart has a title, a unit and the direction that is better. Charts have no decoration and no animation.

## Files

| File | Content |
| --- | --- |
| `build.py` | `python3 brand/build.py brand/files site/src/art` draws the logo, the icon and the avatars. Needs numpy and shapely |
| `pictures.py` | `python3 brand/pictures.py` draws the charts and the diagram of the README and the website from `bench/results`. Needs fonttools, brotli and uharfbuzz |
| `geom.py`, `word.py`, `fox.py` | Outlines of the logo and the fox |
