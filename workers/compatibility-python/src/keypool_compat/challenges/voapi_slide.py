from __future__ import annotations

import base64
from io import BytesIO
from typing import cast

from PIL import Image


def locate_slide_x(*, image_data_url: str, thumb_data_url: str, thumb_y: int) -> int:
    background = decode_image(image_data_url).convert("RGB")
    thumb = decode_image(thumb_data_url).convert("RGBA")
    width, height = thumb.width, thumb.height
    if width <= 0 or height <= 0:
        raise ValueError("slide thumb dimensions are invalid")
    if background.width < width or background.height < height:
        raise ValueError("slide image dimensions are invalid")
    alpha = thumb.getchannel("A")
    inside = [
        (x, y)
        for y in range(height)
        for x in range(width)
        if cast(int, alpha.getpixel((x, y))) > 20
    ]
    if len(inside) < 20:
        inside = [(x, y) for y in range(height) for x in range(width)]
    inside_set = set(inside)
    outside = [
        (x, y)
        for y in range(height)
        for x in range(width)
        if (x, y) not in inside_set
    ]
    if not outside:
        outside = [(0, 0)]
    y_hint = max(0, min(int(thumb_y), background.height - height))
    best_x = 0
    best_score = float("-inf")
    for candidate_y in range(max(0, y_hint - 3), min(background.height - height, y_hint + 3) + 1):
        for candidate_x in range(0, background.width - width + 1):
            inside_mean = mean_luminance(background, candidate_x, candidate_y, inside)
            outside_mean = mean_luminance(background, candidate_x, candidate_y, outside)
            score = outside_mean - inside_mean - abs(candidate_y - y_hint) * 0.1
            if score > best_score:
                best_score = score
                best_x = candidate_x
    return best_x


def decode_image(value: str) -> Image.Image:
    encoded = value.split(",", 1)[1] if value.lower().startswith("data:") and "," in value else value
    try:
        raw = base64.b64decode(encoded, validate=True)
        return Image.open(BytesIO(raw))
    except Exception as exc:
        raise ValueError("slide image data is invalid") from exc


def mean_luminance(
    image: Image.Image,
    offset_x: int,
    offset_y: int,
    points: list[tuple[int, int]],
) -> float:
    total = 0.0
    for x, y in points:
        red, green, blue = cast(
            tuple[int, int, int], image.getpixel((offset_x + x, offset_y + y))
        )
        total += red * 0.299 + green * 0.587 + blue * 0.114
    return total / len(points)
