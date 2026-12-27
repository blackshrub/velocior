# The look of velocior

**The name** is Latin for *faster*. Say it veh-LOH-see-or, write it in lower case, also at the start of a sentence.

**The mark** is a fox's face, and the first letter of the name. In plain text it is `:>`.

**The log is the tape.** In pieces it is Kafka, one piece for each partition. Whole it is velocior.

**The fox** is the quick brown fox of the sentence every teleprinter was tested with. Its tail is the punched tape, so what you follow is always the
tail. **The dog** is the lazy one. It is a good dog: it sleeps, it wakes up late, nobody laughs at it.

**The tape** carries a real message in ITA2, the five-hole code: `THE QUICK BROWN FOX JUMPED OVER THE LAZY DOG'S BACK 1234567890`, the first one sent
over the line between Washington and Moscow, on 30 August 1963. Never draw random holes.

## Colours

| Role | Day | Night |
| --- | --- | --- |
| Ground | `#fbc1cc` | `#1c1936` |
| Fox | `#c6410f`, shade `#8f2c0b` | `#ea6a2c`, shade `#ab471b` |
| Dog | `#ee95a9`, shade `#d76f88` | `#35305f`, shade `#4c4683` |
| Tape and light text | `#fffaf4` | `#fffaf4` |
| Text | `#2a1210` | `#fffaf4` |

A third ground, rust `#b8390a`, is for one block of a page at most.

## Type

Gabarito, 900 for headings and 500 for text ([SIL Open Font License](https://github.com/naipefoundry/gabarito)). The word velocior itself is drawn,
not set: take it from the files.

## Voice

Say the number, then how it was measured. Short sentences and words people use anyway. Where Kafka is better, the table says so.

## Files

`python3 brand/build.py brand/files site/src/art` draws avatars, the word, the mark, the icon, and the tape of the website. The tape in three dimensions on
its first screen is drawn by the page itself (`site/src/scripts/tape3d.ts`).
It needs numpy and shapely. `python3 brand/pictures.py` draws the pictures of the README: the tape that comes together, the chart with the numbers from
`bench/results`, and one log against many. It needs fonttools, brotli and uharfbuzz as well.

The tape comes together once, in five seconds, and is whole from the start for people who asked their system for less motion.

| File | What is in it |
| --- | --- |
| `geom.py` | Outlines, curves, the code on the tape |
| `word.py` | The mark and the letters |
| `fox.py` | The fox: jumping, gathered, sitting, asleep, face |
| `scene.py` | The dog, the tape along any line, the colours |
| `run.py` | The moving scene |
| `build.py` | Sizes and files |
| `pictures.py` | The README: the tape in pieces, the charts |
