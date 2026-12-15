"""In-memory stand-in for the opensearch-py calls OpenSearchIndex makes. It evaluates the query shapes we generate
(bool/filter/term/terms/range, multi_match, knn) and records every request body for assertions."""
import math
import re

from opensearchpy.exceptions import NotFoundError


def tokens(text):
    return [t.rstrip("s") for t in re.findall(r"\w+", (text or "").lower())]


class FakeOpenSearch:
    def __init__(self):
        self.docs, self.created, self.requests, self.fail_knn = {}, {}, [], False
        self.indices = self

    # indices API (self.indices is self)
    def exists(self, index):
        return index in self.created

    def create(self, index, body):
        self.created[index] = body

    def refresh(self, index):
        if index not in self.created:
            raise NotFoundError(404, "index_not_found_exception", {})

    def index(self, index, id, body):
        self.docs[id] = body

    def delete(self, index, id):
        if id not in self.docs:
            raise NotFoundError(404, "not_found", {})
        del self.docs[id]

    def mget(self, index, body):
        return {"docs": [{"_id": i, "found": i in self.docs, "_source": self.docs.get(i)} for i in body["ids"]]}

    def count(self, index, body):
        term = body["query"]["term"]
        field, value = next(iter(term.items()))
        return {"count": sum(d[field] == value for d in self.docs.values())}

    def _matches(self, doc, clause):
        (kind, spec), = clause.items()
        if kind == "term":
            (field, value), = spec.items()
            return doc.get(field) == value
        if kind == "terms":
            (field, values), = spec.items()
            return doc.get(field) in values
        if kind == "range":
            (field, bounds), = spec.items()
            v = doc.get(field)
            return v is not None and v >= bounds.get("gte", "") and v <= bounds.get("lte", "9999")
        raise AssertionError(f"unsupported clause {kind}")

    def search(self, index, body):
        if index not in self.created:
            raise NotFoundError(404, "index_not_found_exception", {})
        self.requests.append(body)
        assert body["size"] <= 10_000
        query, hits = body["query"], []
        if "bool" in query:
            pool = [d for d in self.docs.values() if all(self._matches(d, c) for c in query["bool"]["filter"])]
            mm = query["bool"]["must"][0]["multi_match"]
            words = set(tokens(mm["query"]))
            for d in pool:
                score = sum((2 if f.startswith("title") else 1) * sum(t in words for t in tokens(d[f.split("^")[0]]))
                            for f in mm["fields"])
                if score:
                    hits.append((score, d))
        else:
            if self.fail_knn:
                raise ConnectionError("knn unavailable")
            spec = query["knn"]["embedding"]
            pool = [d for d in self.docs.values() if all(self._matches(d, c) for c in spec["filter"]["bool"]["filter"])]
            for d in pool:
                dot = sum(a * b for a, b in zip(spec["vector"], d["embedding"], strict=True))
                norm = math.sqrt(sum(a * a for a in spec["vector"])) * math.sqrt(sum(b * b for b in d["embedding"]))
                hits.append(((1 + dot / norm) / 2, d))
        hits.sort(key=lambda h: -h[0])
        out = []
        for score, d in hits[: body["size"]]:
            hit = {"_id": d["document_id"], "_score": score, "_source": {k: d.get(k) for k in body["_source"]}}
            if "highlight" in body:
                hit["highlight"] = {"content": [" ".join(f"[{w}]" if t in set(tokens(query["bool"]["must"][0]["multi_match"]["query"])) else w
                                                         for w, t in zip(d["content"].split(), tokens(d["content"]), strict=False))[:150]]}
            out.append(hit)
        return {"hits": {"hits": out}}
