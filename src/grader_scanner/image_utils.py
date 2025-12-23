from typing import Any

import cv2
import numpy as np
from pyzbar import pyzbar


def read_image(filepath: str) -> np.ndarray | None:
    return cv2.imread(filepath)


def decode_qr_codes(image: np.ndarray) -> Any:
    return pyzbar.decode(image, symbols=[pyzbar.ZBarSymbol.QRCODE])


def extract_rect(rect: Any) -> tuple[int, int, int, int]:
    if (
        hasattr(rect, "left")
        and hasattr(rect, "top")
        and hasattr(rect, "width")
        and hasattr(rect, "height")
    ):
        return int(rect.left), int(rect.top), int(rect.width), int(rect.height)
    flat: list[int] = []

    def flatten(t: Any) -> None:
        for el in t:
            if isinstance(el, (tuple, list)):
                flatten(el)
            else:
                flat.append(el)

    flatten(rect)
    if len(flat) >= 4:
        return (flat[0], flat[1], flat[2], flat[3])
    return 0, 0, 0, 0


def crop_image(image: np.ndarray, y: int, h: int) -> np.ndarray:
    if (y + h) >= image.shape[0]:
        return image
    return image[y + h :, :]


def save_image(filepath: str, image: np.ndarray) -> None:
    cv2.imwrite(filepath, image)
