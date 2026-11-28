import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))


def fake_classifier(texts, batch_size=16):
    """Stands in for the HF pipeline: keyword rules; 'BOOM' simulates a model crash."""
    out = []
    for t in texts:
        if "BOOM" in t:
            raise RuntimeError("CUDA out of memory (simulated)")
        low = t.lower()
        if any(w in low for w in ("bad", "awful", "waste", "terrible")):
            out.append({"label": "negative", "score": 0.91})
        elif any(w in low for w in ("great", "love", "excellent", "good")):
            out.append({"label": "positive", "score": 0.95})
        else:
            out.append({"label": "neutral", "score": 0.60})
    return out
