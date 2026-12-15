"""Bootstrap CLI.  python -m streamsearch.admin create-tenant tenant_001 "Tenant One" you@example.com"""
import argparse

from streamsearch import config
from streamsearch.db import make_session_factory
from streamsearch.security import create_member, create_tenant


def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    t = sub.add_parser("create-tenant")
    t.add_argument("tenant_id"), t.add_argument("name"), t.add_argument("owner_email")
    u = sub.add_parser("add-user")
    u.add_argument("tenant_id"), u.add_argument("email"), u.add_argument("role")
    args = parser.parse_args()
    factory = make_session_factory(config.DATABASE_URL)
    with factory() as session:
        if args.cmd == "create-tenant":
            user_id, key, _ = create_tenant(session, args.tenant_id, args.name, args.owner_email)
        else:
            user_id, key, _ = create_member(session, args.tenant_id, args.email, args.role)
    print(f"user_id: {user_id}\napi_key: {key}\n(shown once, store it now)")


if __name__ == "__main__":
    main()
