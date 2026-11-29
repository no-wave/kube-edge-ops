"""비전 드리프트용 손상(4부 공용) — EuroSAT RGB(64×64, uint8 HWC)에 노이즈·블러·밝기 손상을 강도 0~5 로 건다.

중앙(평가)과 엣지(카메라 sim)가 같은 함수를 쓴다. numpy 만 쓴다
  noise       가우스 잡음, 표준편차 SIGMA[강도](0~255 척도)
  blur        가우스 블러, 표준편차 BLUR[강도](픽셀). 분리형 1차원 합성곱
  brightness  밝기 이동, +BRIGHT[강도](0~255 척도). 255 에서 자른다
강도 표는 학생 v0(seed 1,000장)의 정확도가 강도마다 단계적으로 떨어지게 맞췄다(첫 표 σ 8~64 는 강도 1 에서 이미 36%).
강도 0 은 원본이다. rng 를 넘기면 잡음이 재현된다
"""
import numpy as np

KINDS = ("noise", "blur", "brightness")
SIGMA = (0, 2, 4, 6, 9, 13)
BLUR = (0, 0.4, 0.6, 0.8, 1.0, 1.3)
BRIGHT = (0, 8, 16, 25, 35, 50)


def _kernel(s: float) -> np.ndarray:
    r = max(1, int(3 * s + 0.5))
    x = np.arange(-r, r + 1, dtype=np.float32)
    k = np.exp(-(x ** 2) / (2 * s * s))
    return k / k.sum()


def _blur(img: np.ndarray, s: float) -> np.ndarray:
    k = _kernel(s)
    r = len(k) // 2
    x = img.astype(np.float32)
    for axis in (-3, -2):     # H, W (배치가 있어도 된다)
        pad = [(0, 0)] * x.ndim
        pad[axis] = (r, r)
        xp = np.pad(x, pad, mode="reflect")
        n = x.shape[axis]
        x = sum(k[i] * np.take(xp, range(i, i + n), axis=axis) for i in range(len(k)))
    return x


def corrupt(img: np.ndarray, kind: str, severity: int, rng: np.random.Generator | None = None) -> np.ndarray:
    """img: uint8 [..., H, W, 3]. 같은 모양의 uint8 을 돌려준다."""
    if severity <= 0:
        return img
    rng = rng or np.random.default_rng(0)
    if kind == "noise":
        x = img.astype(np.float32) + rng.normal(0, SIGMA[severity], img.shape)
    elif kind == "blur":
        x = _blur(img, BLUR[severity])
    elif kind == "brightness":
        x = img.astype(np.float32) + BRIGHT[severity]
    else:
        raise ValueError(kind)
    return np.clip(x + 0.5, 0, 255).astype(np.uint8)
