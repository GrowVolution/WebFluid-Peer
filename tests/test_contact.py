import dataclasses


class Served:
    def __init__(self, document):
        self.document, self.calls = document, []

    async def get(self, url, path, max_bytes=None):
        from wf_peering.utils.netclient import NetError
        self.calls.append((url, path))
        if self.document is None: raise NetError("UNREACHABLE")
        return self.document


async def _served(client, monkeypatch) -> Served:
    from fluid.services import ContactService, contact
    from fluid.utils.operator import OperatorService
    await OperatorService.maintain()
    served = Served((await client.get("/api/v1/net/operator")).json())
    monkeypatch.setattr(contact.NetClient, "get", served.get)
    ContactService.reset()
    return served


async def test_the_primary_asks_to_contact_its_own_operator(client):
    german = (await client.get("/", headers={ "Accept-Language": "de" })).text
    assert 'data-source="own"' in german
    assert "Wenn Sie die Aufnahme einer weiteren Referenz anfragen möchten, kontaktieren Sie uns." in german
    assert 'href="mailto:kontakt@example.org"' in german and 'href="https://example.org/kontakt"' in german
    assert "Kontaktformular" in german and "Musterweg" not in german.split('id="reference-contact"', 1)[1][:800]
    english = (await client.get("/")).text
    assert "If you would like to request that a further reference be added, please contact us." in english


async def test_a_secondary_shows_the_primary_contact_only_from_the_signed_imprint(fluid, client, monkeypatch):
    from fluid.services import ContactService
    from wf_peering.settings import NET_API
    served = await _served(client, monkeypatch)
    hint = await ContactService.hint(fluid.config, False)
    assert hint["source"] == "primary" and hint["operator"] == "Beispiel Peering e.V." and hint["reason"] is None
    assert hint["contact"] == { "email": "kontakt@example.org", "contact_form": "https://example.org/kontakt" }
    assert hint["verified_at"] and served.calls == [("http://127.0.0.1:8571", f"{NET_API}/operator")]
    assert (await ContactService.hint(fluid.config, False))["verified_at"] == hint["verified_at"]
    assert len(served.calls) == 1

    served.document = None
    kept = await ContactService.refresh(force=True)
    assert kept["contact"] == hint["contact"] and kept["verified_at"] == hint["verified_at"]

    ContactService.verified = dict(ContactService.verified, digest="0" * 64)
    gone = await ContactService.hint(fluid.config, False)
    assert gone["contact"] == {} and gone["reason"] == "CONTACT_UNVERIFIED" and gone["verified_at"] is None
    assert gone["imprint"] == "http://127.0.0.1:8571/imprint" and gone["operator"] == "Beispiel Peering e.V."


async def test_a_forged_or_missing_imprint_never_shows_contact_data(fluid, client, monkeypatch):
    from fluid.services import ContactService
    served = await _served(client, monkeypatch)
    forged = dict(served.document, imprint=dict(served.document["imprint"], email="evil@example.org"))
    served.document = forged
    hint = await ContactService.hint(fluid.config, False)
    assert hint["contact"] == {} and hint["reason"] == "CONTACT_UNVERIFIED"
    ContactService.reset()
    served.document = { "imprint": "not a mapping" }
    assert (await ContactService.hint(fluid.config, False))["contact"] == {}
    ContactService.reset()
    served.document = None
    assert (await ContactService.hint(fluid.config, False))["contact"] == {}
    calls = len(served.calls)
    await ContactService.hint(fluid.config, False)
    assert len(served.calls) == calls


async def test_the_rendered_secondary_dashboard_names_the_primary_operator(client, monkeypatch):
    from wf_peering.role import current
    served = await _served(client, monkeypatch)
    role = current()
    monkeypatch.setattr(role, "topology", dataclasses.replace(role.topology, primary=False))
    german = (await client.get("/", headers={ "Accept-Language": "de" })).text
    assert 'data-source="primary"' in german
    assert "Referenzen nimmt nur der Betreiber des Primärmasters auf, Beispiel Peering e.V." in german
    assert 'href="mailto:kontakt@example.org"' in german and "gegen dessen signierte Betreibererklärung geprüft" in german
    english = (await client.get("/")).text
    assert "Only the operator of the primary master, Beispiel Peering e.V., adds references." in english
    served.document = None
    from fluid.services import ContactService
    ContactService.reset()
    offline = (await client.get("/", headers={ "Accept-Language": "de" })).text
    block = offline.split('id="reference-contact"', 1)[1].split("</p>", 1)[0]
    assert "kontakt@example.org" not in block and "lassen sich derzeit nicht bestätigen" in block
    assert 'href="http://127.0.0.1:8571/imprint"' in block
