use super::*;

const PASSWORDS: [&[u8]; 3] = [
    b"application-secret-zero",
    b"application-secret-one",
    b"application-secret-two",
];

fn principal(index: usize, reference: &str) -> CatalogPrincipal {
    CatalogPrincipal {
        name: PRINCIPAL_NAMES[index].to_owned(),
        secret_reference: SecretReference::new(reference).unwrap(),
    }
}

fn identity() -> ApplicationIdentity {
    ApplicationIdentity::from_parts(
        [
            principal(0, "file:/private/tmp/ms140-principal-0"),
            principal(1, "file:/private/tmp/ms140-principal-1"),
            principal(2, "file:/private/tmp/ms140-principal-2"),
        ],
        PASSWORDS.map(<[u8]>::to_vec),
    )
    .unwrap()
}

#[test]
fn authenticates_only_the_selected_fixed_principal() {
    let identities = identity();
    for (slot, credential) in PASSWORDS.into_iter().enumerate() {
        let principal = identities
            .authenticate(u8::try_from(slot).unwrap(), credential)
            .unwrap();
        assert_eq!(principal.id().slot(), u8::try_from(slot).unwrap());
        assert_eq!(identities.name(&principal), PRINCIPAL_NAMES[slot]);
    }
    assert!(identities.authenticate(0, PASSWORDS[1]).is_none());
    assert!(identities.authenticate(1, PASSWORDS[0]).is_none());
    assert!(identities.authenticate(3, PASSWORDS[0]).is_none());
    assert!(
        identities
            .authenticate(0, b"name-and-cursor-only")
            .is_none()
    );
    assert!(identities.authenticate(0, b"short").is_none());
}

#[test]
fn only_the_exact_catalog_select_grant_authorizes_an_object() {
    let identities = identity();
    let principal = identities.authenticate(1, PASSWORDS[1]).unwrap();
    let schema_id = SchemaId([1; 16]);
    let view_id = ViewId([2; 16]);
    let grant = CatalogGrant {
        principal: PRINCIPAL_NAMES[1].to_owned(),
        schema_id,
        view_id,
        privilege: CatalogPrivilege::Select,
    };
    assert!(identities.has_select(&principal, std::slice::from_ref(&grant), schema_id, view_id));
    assert!(!identities.has_select(&principal, &[], schema_id, view_id));
    assert!(!identities.has_select(
        &principal,
        std::slice::from_ref(&grant),
        SchemaId([3; 16]),
        view_id
    ));
    assert!(!identities.has_select(
        &principal,
        std::slice::from_ref(&grant),
        schema_id,
        ViewId([4; 16])
    ));
    let wrong_principal = CatalogGrant {
        principal: PRINCIPAL_NAMES[0].to_owned(),
        ..grant
    };
    assert!(!identities.has_select(&principal, &[wrong_principal], schema_id, view_id));
}

#[test]
fn rejects_duplicate_credentials_references_and_non_file_sources() {
    let mut credentials = PASSWORDS.map(<[u8]>::to_vec);
    credentials[1] = credentials[0].clone();
    assert!(
        ApplicationIdentity::from_parts(
            [
                principal(0, "file:/private/tmp/ms140-principal-0"),
                principal(1, "file:/private/tmp/ms140-principal-1"),
                principal(2, "file:/private/tmp/ms140-principal-2"),
            ],
            credentials,
        )
        .is_err()
    );

    assert!(
        ApplicationIdentity::from_parts(
            [
                principal(0, "file:/private/tmp/ms140-principal-0"),
                principal(1, "file:/private/tmp/ms140-principal-0"),
                principal(2, "file:/private/tmp/ms140-principal-2"),
            ],
            PASSWORDS.map(<[u8]>::to_vec),
        )
        .is_err()
    );

    let mut principals = [
        principal(0, "file:/private/tmp/ms140-principal-0"),
        principal(1, "file:/private/tmp/ms140-principal-1"),
        principal(2, "file:/private/tmp/ms140-principal-2"),
    ];
    principals[2].secret_reference = SecretReference::new("env:MS140_APP_PASSWORD")
        .expect("the reference type accepts environment references");
    assert!(ApplicationIdentity::from_parts(principals, PASSWORDS.map(<[u8]>::to_vec),).is_err());
}

#[test]
fn debug_and_catalog_view_do_not_expose_credentials() {
    let identities = identity();
    let debug = format!("{identities:?}");
    assert_eq!(debug, "ApplicationIdentity([redacted])");
    for principal in identities.catalog_principals() {
        assert!(PRINCIPAL_NAMES.contains(&principal.name.as_str()));
        assert!(principal.secret_reference.as_str().starts_with("file:/"));
        assert!(
            !PASSWORDS
                .iter()
                .any(|password| principal.secret_reference.as_str().as_bytes() == *password)
        );
    }
}
