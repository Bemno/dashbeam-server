"""Builds src/locales/<lang>.json from i18n/.

Strings the DashBeam app already has are taken from its translations (i18n/map.json
maps our key to the app's key); the rest come from i18n/<lang>.json. Run after
changing i18n/ or after updating the upstream checkout:

    python tools/build_locales.py [path/to/dashbeam/frontend/src/locales]
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LANGS = {
    "ar": "العربية", "bn": "বাংলা", "cs": "Čeština", "de": "Deutsch", "en": "English",
    "es": "Español", "fa": "فارسی", "fr": "Français", "hi": "हिन्दी", "hu": "Magyar",
    "it": "Italiano", "ja": "日本語", "km": "ខ្មែរ", "ko": "한국어", "no": "Norsk",
    "pl": "Polski", "pt-BR": "Português (Brasil)", "ru": "Русский", "sr": "Srpski",
    "sv": "Svenska", "th": "ไทย", "tr": "Türkçe", "uk": "Українська",
    "uz-Latn": "Oʻzbekcha", "zh-CN": "简体中文", "zh-TW": "繁體中文",
}


def load(path):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def lookup(tree, dotted):
    for part in dotted.split("."):
        if not isinstance(tree, dict) or part not in tree:
            return None
        tree = tree[part]
    return tree if isinstance(tree, str) else None


def main():
    upstream = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "upstream/frontend/src/locales"
    mapping = load(ROOT / "i18n/map.json")
    own_en = load(ROOT / "i18n/en.json")
    up_en = load(upstream / "en/common.json")
    keys = sorted(set(mapping) | set(own_en))
    out_dir = ROOT / "src/locales"
    out_dir.mkdir(exist_ok=True)
    problems = 0
    for lang in LANGS:
        up = load(upstream / lang / "common.json")
        own = load(ROOT / f"i18n/{lang}.json")
        result, missing = {}, []
        for key in keys:
            value = own.get(key)
            if value is None and key in mapping:
                value = lookup(up, mapping[key])
            if value is None:
                missing.append(key)
                value = own_en.get(key) or lookup(up_en, mapping.get(key, ""))
            result[key] = value
        unknown = set(own) - set(keys)
        if missing or unknown:
            problems += 1
            print(f"{lang}: {len(missing)} missing {missing[:6]}, unknown {sorted(unknown)[:6]}")
        result["_lang"] = lang
        (out_dir / f"{lang}.json").write_text(
            json.dumps(result, ensure_ascii=False, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    (out_dir / "languages.json").write_text(json.dumps(LANGS, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"{len(LANGS)} languages, {len(keys)} keys, {problems} with gaps")


main()
