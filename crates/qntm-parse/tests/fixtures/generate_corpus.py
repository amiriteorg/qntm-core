#!/usr/bin/env python3
"""Generates corpus-v1.tsv: 2,000 grammar-template release names with expected
parses. The 25 hand-checked seed cases in tests/corpus.rs remain the smoke
set; this generated fixture gives parser changes a broad regression net while
human-reviewed real-world names continue to be added (docs/GAPS.md)."""

from pathlib import Path

TITLES = [
    "Northern Lights", "Quiet Harbor", "Solar Drift", "Paper Kites", "Blue Orchard",
    "Night Signal", "Copper Moon", "Silent Pier", "Glass Garden", "Wild Meridian",
    "Silver Current", "Distant Shores", "Amber Fields", "Summer Static", "Winter Archive",
    "Cedar Lines", "Golden Interval", "Hollow Crown", "Iron Meadow", "Velvet Horizon",
    "Crystal Harbor", "Lunar Garden", "Rustic Signal", "Painted Desert", "Electric Tide",
    "Hidden Valley", "Broken Compass", "Bright Machinery", "Last Lighthouse", "Slow Rivers",
    "Open Sky", "Deep Frequency", "Small Hours", "Final Orbit", "Paper Lanterns",
    "Old Cartography", "Common Thread", "New Wilderness", "Pale Horizon", "Second Sun",
]

RESOLUTIONS = [("2160p", "2160p"), ("1080p", "1080p"), ("720p", "720p"), ("480p", "480p"), ("4K", "2160p")]
SOURCES = ["WEB-DL", "WEBRip", "BluRay", "HDTV", "REMUX"]
CODECS = [("x264", "x264"), ("x265", "x265"), ("HEVC", "x265"), ("H.264", "x264"), ("AV1", "AV1")]
AUDIOS = [("DDP5.1", "DD"), ("AAC", "AAC"), ("Atmos", "Atmos"), ("DTS-HD", "DTS-HD"), ("FLAC", "FLAC")]
HDRS = [("", None), ("DV", "DV"), ("HDR10+", "HDR10+"), ("HDR10", "HDR10"), ("HDR", "HDR")]
LANGS = [("", [], False), ("FRENCH", ["fr"], False), ("GERMAN", ["de"], False),
         ("SPANISH", ["es"], False), ("MULTI", [], True), ("MULTI.FRENCH", ["fr"], True)]

rows = []
def add(raw, title, kind, year="", resolution="", source="", codec="", hdr="", audio="",
        season="", episode="", episode_end="", complete="false", group="", languages="", multi="false"):
    rows.append("\t".join([raw, title, kind, year, resolution, source, codec, hdr, audio,
                           season, episode, episode_end, complete, group, ",".join(languages), multi]).replace("\n", " "))

# 1,200 movies
for i in range(1200):
    title = TITLES[i % len(TITLES)]
    dotted = title.replace(" ", ".")
    year = 1985 + (i % 40)
    res_tok, res_exp = RESOLUTIONS[i % len(RESOLUTIONS)]
    source = SOURCES[(i // 3) % len(SOURCES)]
    codec_tok, codec_exp = CODECS[(i // 5) % len(CODECS)]
    audio_tok, audio_exp = AUDIOS[(i // 7) % len(AUDIOS)]
    hdr_tok, hdr_exp = HDRS[(i // 11) % len(HDRS)]
    lang_tok, lang_exp, multi_exp = LANGS[(i // 13) % len(LANGS)]
    group = f"GRP{i:04d}"
    parts = [dotted, str(year)]
    if lang_tok:
        parts.append(lang_tok)
    parts.append(res_tok)
    parts.append(source)
    if hdr_tok:
        parts.append(hdr_tok)
    parts.extend([codec_tok, audio_tok])
    raw = ".".join(parts) + f"-{group}"
    add(raw, title, "movie", year=str(year), resolution=res_exp, source=source,
        codec=codec_exp, hdr=hdr_exp or "", audio=audio_exp, group=group,
        languages=lang_exp, multi=str(multi_exp).lower())

# 500 series episodes / packs
for i in range(690):
    title = TITLES[(i * 3 + 1) % len(TITLES)]
    dotted = title.replace(" ", ".")
    year = 2005 + (i % 20)
    res_tok, res_exp = RESOLUTIONS[(i + 1) % len(RESOLUTIONS)]
    source = SOURCES[(i + 2) % len(SOURCES)]
    codec_tok, codec_exp = CODECS[(i + 23) % len(CODECS)]
    lang_tok, lang_exp, multi_exp = LANGS[(i + 5) % len(LANGS)]
    group = f"TVG{i:04d}"
    parts = [dotted, str(year)]
    if lang_tok:
        parts.append(lang_tok)
    if i % 5 == 4:
        season = 1 + (i % 8)
        parts.append(f"S{season:02d}")
        raw = ".".join(parts + [res_tok, source, codec_tok]) + f"-{group}"
        add(raw, title, "series", year=str(year), resolution=res_exp, source=source,
            codec=codec_exp, season=str(season), complete="true", group=group,
            languages=lang_exp, multi=str(multi_exp).lower())
    elif i % 11 == 10:
        season = 1 + (i % 6)
        end = 2 + (i % 5)
        parts.append(f"S{season:02d}E{end:02d}E{end + 1:02d}")
        raw = ".".join(parts + [res_tok, source, codec_tok]) + f"-{group}"
        add(raw, title, "series", year=str(year), resolution=res_exp, source=source,
            codec=codec_exp, season=str(season), episode=str(end), episode_end=str(end + 1),
            group=group, languages=lang_exp, multi=str(multi_exp).lower())
    else:
        season = 1 + (i % 10)
        episode = 1 + (i % 20)
        parts.append(f"S{season:02d}E{episode:02d}")
        raw = ".".join(parts + [res_tok, source, codec_tok]) + f"-{group}"
        add(raw, title, "series", year=str(year), resolution=res_exp, source=source,
            codec=codec_exp, season=str(season), episode=str(episode), group=group,
            languages=lang_exp, multi=str(multi_exp).lower())

# 50 anime fansub entries
for i in range(50):
    title = TITLES[(i * 7 + 2) % len(TITLES)]
    episode = 1 + (i * 3) % 24
    group = "SubsPlease" if i % 2 == 0 else "Erai-raws"
    crc = f"{0xA00000 + i * 977:08X}"
    res = "1080p" if i % 4 else "720p"
    raw = f"[{group}] {title} - {episode:02d} ({res}) [{crc}].mkv"
    add(raw, title, "anime", resolution=res, episode=str(episode), group=group)

# 20 music
for i in range(20):
    artist = TITLES[(i * 11) % len(TITLES)]
    album = TITLES[(i * 13 + 5) % len(TITLES)]
    year = 2000 + (i % 24)
    raw = f"{artist} - {album} ({year}).FLAC"
    add(raw, f"{artist} {album}", "music", year=str(year))

# 20 books
for i in range(20):
    author = TITLES[(i * 17) % len(TITLES)]
    book = TITLES[(i * 19 + 3) % len(TITLES)]
    raw = f"{author} - {book}.epub"
    add(raw, f"{author} {book}", "book")

# 20 software
for i in range(20):
    app = TITLES[(i * 23) % len(TITLES)].replace(" ", "")
    ver = f"{1 + i % 5}.{i % 10}.{i % 3}"
    raw = f"{app} v{ver} Setup.exe"
    add(raw, f"{app} v{ver.replace('.', ' ')} Setup", "software")

assert len(rows) == 2000, len(rows)
assert len(set(r.split("\t")[0] for r in rows)) == 2000
out = Path(__file__).with_name("corpus-v1.tsv")
out.write_text("\n".join(rows) + "\n", encoding="utf-8")
print(f"wrote {len(rows)} rows to {out}")
