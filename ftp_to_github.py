"""
ftp_to_github.py
Downloads inventory files from vendor FTP servers and commits them
directly to this GitHub repository. Google Apps Script then fetches
the raw file URL — no Drive permissions needed.
"""

import ftplib
import io
import os
import base64
import json
import csv
import urllib.request
import urllib.error

# ── CONFIGURATION ─────────────────────────────────────────────────────────────

def excel_to_csv(file_bytes, filename):
    """Convert Excel file bytes to CSV string. Requires openpyxl."""
    try:
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(file_bytes), read_only=True, data_only=True)
        ws = wb.active
        output = io.StringIO()
        writer = csv.writer(output)
        for row in ws.iter_rows(values_only=True):
            writer.writerow(['' if v is None else str(v) for v in row])
        wb.close()
        return output.getvalue().encode('utf-8')
    except Exception as e:
        print(f'  Excel conversion failed: {e} — uploading as-is')
        return file_bytes


HEADER_PATTERNS = [  # target column -> regex for the vendor's own header name
    ('SKU', r'product\s*code|item\s*(no|number|#)?$|^sku$|model'),
    ('UPC', r'upc|ean|barcode'),
    ('Description', r'desc'),
    ('Quantity', r'^(?!.*future).*(avail|on\s*hand|stock|qty|quan)'),
]


def normalize_columns(file_bytes, headers):
    """Return CSV bytes whose header row is `headers`.
    - Headerless file (first row is data): columns are taken by position.
    - File with its own header row: columns are mapped by name (HEADER_PATTERNS);
      any column not recognised keeps its original name after the mapped ones."""
    text = file_bytes.decode('utf-8-sig', errors='replace')
    lines = [l for l in text.splitlines() if l.strip()]
    if not lines:
        return file_bytes
    delim = '\t' if '\t' in lines[0] else ','
    rows = list(csv.reader(lines, delimiter=delim))
    first = [c.strip() for c in rows[0]]
    has_header = len(first) > 1 and not any(ch.isdigit() for ch in first[1]) and any(c.isalpha() for c in first[1])
    out = io.StringIO()
    w = csv.writer(out)
    if not has_header:
        print(f'  Headerless {"tab" if delim == chr(9) else "comma"} file — adding headers by position')
        w.writerow(headers)
        for r in rows:
            w.writerow([c.strip() for c in r])
        return out.getvalue().encode('utf-8')
    import re
    idx, used = {}, set()
    for target, pat in HEADER_PATTERNS:
        for i, name in enumerate(first):
            if i not in used and re.search(pat, name, re.I):
                idx[target] = i
                used.add(i)
                break
    missing = [t for t, _ in HEADER_PATTERNS if t not in idx and t in ('SKU', 'Quantity')]
    if missing:
        raise Exception(f'Could not find column(s) {missing} in vendor headers {first}')
    order = [t for t, _ in HEADER_PATTERNS if t in idx]
    rest = [i for i in range(len(first)) if i not in used]
    print(f'  Vendor headers {first} -> mapped {dict((t, first[idx[t]]) for t in order)}')
    w.writerow(order + [first[i] for i in rest])
    for r in rows[1:]:
        r = r + [''] * (len(first) - len(r))
        w.writerow([r[idx[t]].strip() for t in order] + [r[i].strip() for i in rest])
    return out.getvalue().encode('utf-8')


VENDORS = [
    {
        'name': 'SW Corp (Anzzi / Spa World / Meditub)',
        'ftp_host': 'c122276.sgvps.net',
        'ftp_port': 21,
        'ftp_user': 'swinventory@swcorp.com',
        'ftp_pass': os.environ['FTP_SWCORP_PASS'],
        'ftp_path': '/SW Inventory Feed_Private Dealer.csv',
        'repo_path': 'inventory/swcorp.csv',  # path in the GitHub repo
    },
    {
        # EGLO USA / Thesis — login from James Graff, Dec 16 2026. Password lives in the
        # GitHub secret FTP_EGLO_PASS. The exact file name isn't known, so the script
        # searches these folders for the newest inventory/stock file.
        'name': 'Eglo (Thesis)',
        'ftp_host': 'support.eglo.com',
        'ftp_port': 21,
        'ftp_user': 'eglo.usa.ro',
        'ftp_pass': os.environ.get('FTP_EGLO_PASS', ''),
        'ftp_path': '',
        'search_dirs': ['/', '/FTP_Files'],
        'repo_path': 'inventory/eglo.csv',
        'convert_excel': True,
        # EGLO's file is tab-separated with no header row:
        # item no, UPC, description, qty available, (2nd qty, always 0), (blank)
        'tsv_headers': ['SKU', 'UPC', 'Description', 'Quantity', 'Quantity2', 'Extra'],
    },
    {
        'name': 'Nourison',
        'ftp_host': 'b2b.nourison.net',
        'ftp_port': 21,
        'ftp_user': '100559',
        'ftp_pass': os.environ['FTP_NOURISON_PASS'],
        'ftp_path': '/100559/Nourison_Inventory.xlsx',
        'repo_path': 'inventory/nourison.csv',
        'convert_excel': True,
        'use_tls': True,
    },
]

GITHUB_TOKEN  = os.environ['GITHUB_TOKEN']
GITHUB_REPO   = os.environ['GITHUB_REPOSITORY']  # e.g. "yourusername/studiolx-ftp-sync"
GITHUB_BRANCH = 'main'

# ── GITHUB API HELPERS ────────────────────────────────────────────────────────

def github_request(method, path, data=None):
    """Make a GitHub API request."""
    url = f'https://api.github.com{path}'
    headers = {
        'Authorization': f'token {GITHUB_TOKEN}',
        'Accept': 'application/vnd.github.v3+json',
        'Content-Type': 'application/json',
    }
    body = json.dumps(data).encode() if data else None
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req) as resp:
            return json.loads(resp.read())
    except urllib.error.HTTPError as e:
        body = e.read().decode()
        raise Exception(f'GitHub API {method} {path} failed: {e.code} {body}')


def get_file_sha(repo_path):
    """Get the SHA of an existing file (needed for updates). Returns None if file doesn't exist."""
    try:
        result = github_request('GET', f'/repos/{GITHUB_REPO}/contents/{repo_path}')
        return result.get('sha')
    except Exception:
        return None


def commit_file(repo_path, content_bytes, commit_message):
    """Write file to disk (git push handled by workflow) or upload via API."""
    if os.environ.get('USE_GIT_PUSH') == 'true':
        # Write to disk — workflow will git commit and push
        os.makedirs(os.path.dirname(repo_path) if os.path.dirname(repo_path) else '.', exist_ok=True)
        with open(repo_path, 'wb') as f:
            f.write(content_bytes)
        print(f'  Wrote to disk: {repo_path} ({len(content_bytes)/1024:.1f} KB)')
    else:
        # Upload via GitHub API (only works for files < ~50MB)
        sha = get_file_sha(repo_path)
        content_b64 = base64.b64encode(content_bytes).decode()
        data = {
            'message': commit_message,
            'content': content_b64,
            'branch': GITHUB_BRANCH,
        }
        if sha:
            data['sha'] = sha
        github_request('PUT', f'/repos/{GITHUB_REPO}/contents/{repo_path}', data)


# ── FTP DOWNLOAD ──────────────────────────────────────────────────────────────

INVENTORY_WORDS = ('inventory', 'inv', 'stock', 'avail')
DATA_EXTS = ('.csv', '.xlsx', '.xls', '.txt')


def find_newest_inventory_file(ftp, search_dirs):
    """Look through the given folders for inventory-like data files and return
    the path of the most recently modified one."""
    found = []
    for d in search_dirs:
        try:
            names = ftp.nlst(d)
        except ftplib.all_errors as e:
            print(f'  (could not list {d}: {e})')
            continue
        print(f'  Folder {d}: {len(names)} entries')
        for n in names:
            path = n if n.startswith('/') else (d.rstrip('/') + '/' + n)
            base = path.rsplit('/', 1)[-1]
            print(f'    {base}')
            low = base.lower()
            if not low.endswith(DATA_EXTS) or not any(w in low for w in INVENTORY_WORDS):
                continue
            try:
                stamp = ftp.voidcmd(f'MDTM {path}')[4:].strip()
            except ftplib.all_errors:
                stamp = ''
            found.append((stamp, path))
    if not found:
        raise Exception('No inventory file found in ' + ', '.join(search_dirs) + ' — see the listing above')
    found.sort()
    print(f'  Inventory files found: {[p for _, p in found]}')
    return found[-1][1]


def download_from_ftp(host, port, user, password, remote_path, use_tls=False, list_files=False, search_dirs=None):
    """Connect to FTP/FTPS server and download a file. Returns (bytes, path)."""
    print(f'  Connecting to {"FTPS" if use_tls else "FTP"} {host}:{port} as {user}...')
    buf = io.BytesIO()
    ftp_class = ftplib.FTP_TLS if use_tls else ftplib.FTP
    with ftp_class() as ftp:
        ftp.connect(host, port, timeout=30)
        ftp.login(user, password)
        if use_tls:
            ftp.prot_p()  # Switch to secure data connection
        ftp.set_pasv(True)
        if search_dirs and not remote_path:
            remote_path = find_newest_inventory_file(ftp, search_dirs)
        elif list_files or not remote_path:
            # List directory to find the inventory file
            files = []
            ftp.retrlines('LIST', files.append)
            print(f'  Directory listing:')
            for f in files:
                print(f'    {f}')
            # Try to find inventory file automatically
            for f in files:
                parts = f.split()
                fname = parts[-1] if parts else ''
                if any(x in fname.lower() for x in ['inventory', 'inv', 'stock']):
                    remote_path = '/' + fname
                    print(f'  Auto-detected file: {remote_path}')
                    break
            if not remote_path:
                raise Exception('Could not find inventory file — check directory listing above')
        print(f'  Downloading: {remote_path}')
        ftp.retrbinary(f'RETR {remote_path}', buf.write)
    size_kb = buf.tell() / 1024
    print(f'  Downloaded {size_kb:.1f} KB')
    return buf.getvalue(), remote_path


# ── MAIN ──────────────────────────────────────────────────────────────────────

def main():
    from datetime import datetime
    print('=== FTP → GitHub Inventory Sync ===')
    print()

    success = 0
    failed  = 0

    for vendor in VENDORS:
        print(f'── {vendor["name"]} ──')
        if not vendor['ftp_pass']:
            print('  ✗ SKIPPED: no password secret set for this vendor')
            failed += 1
            continue
        try:
            # Download from FTP
            file_bytes, got_path = download_from_ftp(
                vendor['ftp_host'],
                vendor['ftp_port'],
                vendor['ftp_user'],
                vendor['ftp_pass'],
                vendor['ftp_path'],
                use_tls=vendor.get('use_tls', False),
                list_files=vendor.get('list_files', False),
                search_dirs=vendor.get('search_dirs'),
            )

            # Convert Excel to CSV if needed
            if vendor.get('convert_excel') and got_path.lower().endswith(('.xlsx', '.xlsm')):
                print(f'  Converting Excel to CSV...')
                file_bytes = excel_to_csv(file_bytes, got_path)

            # Normalize to a CSV with the fixed headers the inventory script expects
            # (SKU, UPC, Description, Quantity, ...), whether the vendor sends a headerless
            # tab-separated file or a CSV with its own header names.
            if vendor.get('tsv_headers'):
                file_bytes = normalize_columns(file_bytes, vendor['tsv_headers'])

            # Commit to GitHub repo
            commit_msg = f'inventory: update {vendor["name"]} — {datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")}'
            commit_file(vendor['repo_path'], file_bytes, commit_msg)
            print(f'  ✓ Committed to {vendor["repo_path"]}')
            success += 1

        except Exception as e:
            print(f'  ✗ ERROR: {e}')
            failed += 1

    print()
    print(f'=== Done: {success} succeeded, {failed} failed ===')
    if failed > 0:
        exit(1)


if __name__ == '__main__':
    main()
