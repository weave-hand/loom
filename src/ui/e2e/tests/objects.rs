#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    reason = "rust_test body: assertions unwrap/expect and a failed browser start panics"
)]
//! Objects-surface e2e: the surface is nav-reachable, picking a type loads that
//! type's instances into the table, clicking a row opens the detail drawer, and the
//! whole location (type + open object) survives a reload — the point of putting both
//! selection levels in the URL.

use std::time::Duration;

use fantoccini::{Client, Locator};
use loom_ui_e2e::{sign_in, start_backend_with_objects, start_browser};

/// Wait until `label` is the active surface.
async fn await_surface(client: &Client, label: &str) {
    let xpath = format!("//nav//button[text()='{label}'][contains(@class,'active')]");
    client
        .wait()
        .for_element(Locator::XPath(&xpath))
        .await
        .unwrap_or_else(|e| panic!("surface {label} never became active: {e}"));
}

/// The browser's current `location.hash`.
async fn hash(client: &Client) -> String {
    client
        .execute("return window.location.hash;", vec![])
        .await
        .expect("read location.hash")
        .as_str()
        .expect("hash is a string")
        .to_string()
}

/// Click `xpath` until the hash becomes `want`. The row-select callback is inert
/// until the ontology type DETAILS have loaded (they carry the identity property the
/// `?obj=` value is built from), and nothing the table renders signals that, so a
/// one-shot click races it. Re-clicking is harmless — pushing the same hash fires no
/// `hashchange` and adds no history entry.
async fn click_until_hash(client: &Client, xpath: &str, want: &str) {
    for _ in 0..50 {
        if let Ok(el) = client.find(Locator::XPath(xpath)).await {
            #[expect(
                clippy::let_underscore_must_use,
                reason = "a click that fails (e.g. element went stale mid-retry) is harmless \
                          here — the loop just tries again next iteration"
            )]
            let _ = el.click().await;
        }
        if hash(client).await == want {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!(
        "clicking {xpath} never produced hash {want} (last: {})",
        hash(client).await
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn objects_surface_flow() {
    let fx = control_plane_postgres::fixture::PgFixture::shared();
    let backend = start_backend_with_objects(fx).await;
    let browser = start_browser()
        .await
        .expect("vendored browser must start (RE image / dev-box host libs)");
    let c = &browser.client;

    sign_in(c, &backend.base_url).await;

    // 1. The surface is nav-reachable and owns its slug.
    c.find(Locator::XPath("//nav//button[text()='Objects']"))
        .await
        .expect("Objects nav button")
        .click()
        .await
        .unwrap();
    await_surface(c, "Objects").await;
    assert_eq!(hash(c).await, "#/objects");

    // 2. Picking a type puts it in the URL and loads its instances.
    c.wait()
        .for_element(Locator::XPath(
            "//button[contains(@class,'chip')][text()='Customer']",
        ))
        .await
        .expect("the seeded type must appear in the picker")
        .click()
        .await
        .unwrap();
    // `ObjectTableRow::cells()` (src/ui/src/surfaces/objects.rs) wraps every cell
    // value in a `<span>`, so the rendered cell is `<td><span>CA</span></td>` —
    // XPath's `text()=` only matches a node's DIRECT text children (the `<span>`
    // element itself, not the text inside it), so it would never match here. `.='CA'`
    // matches on the td's string-value (all descendant text concatenated), which is
    // exactly `CA`.
    c.wait()
        .for_element(Locator::XPath("//td[.='CA']"))
        .await
        .expect("the seeded rows must render");
    assert_eq!(hash(c).await, "#/objects/Customer");

    // 3. Clicking a row opens the drawer, keyed by the identity value.
    click_until_hash(c, "//td[.='CA']", "#/objects/Customer?obj=1").await;
    let title = c
        .wait()
        .for_element(Locator::Css(".shell-drawer .title"))
        .await
        .expect("selecting a row must open the drawer")
        .text()
        .await
        .unwrap();
    assert_eq!(title, "1", "the drawer is titled by the identity value");

    // 4. …and the whole two-level location survives a reload.
    c.refresh().await.unwrap();
    await_surface(c, "Objects").await;
    let title = c
        .wait()
        .for_element(Locator::Css(".shell-drawer .title"))
        .await
        .expect("the drawer must reopen after a reload")
        .text()
        .await
        .unwrap();
    assert_eq!(title, "1");
    assert_eq!(hash(c).await, "#/objects/Customer?obj=1");

    c.clone().close().await.unwrap();
}
