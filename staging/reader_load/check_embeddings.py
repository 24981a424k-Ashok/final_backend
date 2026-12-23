"""Offline verification cache regression for the full CPU runtime."""
import torch
from src.verification import verifier


class Encoder:
    def __init__(self):
        self.batches = []

    def encode(self, texts, convert_to_tensor):
        assert convert_to_tensor
        self.batches.append(texts)
        return torch.tensor([[len(t), sum(map(ord, t))] for t in texts])


def main():
    encode = verifier._recent_embeddings
    model = Encoder()
    first = encode(model, ["first", "second", "first"])
    assert model.batches == [["first", "second"]]
    assert torch.equal(first[0], first[2])
    again = encode(model, ["second", "first"])
    assert torch.equal(first[[1, 0]], again) and len(model.batches) == 1
    edited = encode(model, ["first", "edited"])
    assert model.batches[-1] == ["edited"]
    assert torch.equal(first[0], edited[0])
    assert not torch.equal(first[1], edited[1])
    replacement = Encoder()
    encode(replacement, ["first"])
    assert replacement.batches == [["first"]]
    texts = [str(i) for i in range(verifier._EMBEDDING_LIMIT + 10)]
    result = encode(replacement, texts)
    assert len(result) == len(texts)
    assert len(verifier._previous_embeddings[1]) == verifier._EMBEDDING_LIMIT
    encode(replacement, texts)
    assert replacement.batches[-1] == texts[-10:]
    print("PASS unchanged, edited, duplicate, reordered and evicted articles and model replacement")


if __name__ == "__main__":
    main()
