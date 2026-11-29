"""Validate the headers of GitHub issue reply notifications delivered by Gmail.

The reader must preserve the Gmail-received Authentication-Results header. This binds a
notification to a comment; it does not interpret or approve the comment's contents.
"""
import re

HEADERS = frozenset({'message-id', 'in-reply-to', 'references', 'list-id',
                     'x-github-sender', 'x-github-recipient', 'authentication-results'})
REPO = r'[A-Za-z0-9][A-Za-z0-9_.-]{0,99}/[A-Za-z0-9_.-]{1,100}'
LOGIN = r'[A-Za-z0-9][A-Za-z0-9-]{0,38}(?:\[bot\])?'
MESSAGE = re.compile(rf'<({REPO})/issues/([1-9][0-9]*)/([1-9][0-9]*)@github\.com>')
ROOT = re.compile(rf'<({REPO})/issues/([1-9][0-9]*)@github\.com>')


def binding(repo, issue, recipient):
    if (not isinstance(repo, str) or not re.fullmatch(REPO, repo) or type(issue) is not int
            or not 0 < issue < 2**63 or not isinstance(recipient, str) or not re.fullmatch(LOGIN, recipient)):
        raise ValueError('GitHub binding needs --github-repo owner/repo, positive --github-issue '
                         'and --github-recipient login')
    return {'provider': 'github', 'repo': repo.lower(), 'issue': issue, 'recipient': recipient.lower()}


def headers(raw):
    """Keep bounded provenance fields only; ambiguous/invalid header maps fail closed."""
    if not isinstance(raw, dict):
        return {}
    out = {}
    for key, value in raw.items():
        if not isinstance(key, str) or key.lower() not in HEADERS:
            continue
        name = key.lower()
        if (name in out or not isinstance(value, str) or len(value) > 8192
                or any(ord(c) < 32 and c != '\t' for c in value)):
            return {}
        out[name] = value.strip()
    return out


def provenance(record):
    """A self-consistent authenticated reply, None for an issue-root notification, or ValueError.

    From and Gmail thread are checked by the caller. Never derive a URL from an unchecked header.
    """
    h = record.get('headers', {})
    auth = h.get('authentication-results', '').lower()
    parts = [part.strip() for part in auth.split(';')]
    if (not parts or parts[0] != 'mx.google.com'
            or not any(re.match(r'dkim=pass\b', p) and re.search(r'header\.(?:i=@|d=)github\.com(?:\s|$)', p)
                       for p in parts[1:])
            or not any(re.match(r'dmarc=pass\b', p) and re.search(r'header\.from=github\.com(?:\s|$)', p)
                       for p in parts[1:])):
        raise ValueError('missing authenticated GitHub provenance')
    message = h.get('message-id', '')
    if ROOT.fullmatch(message):
        return None
    match = MESSAGE.fullmatch(message)
    if not match:
        raise ValueError('missing GitHub issue comment Message-ID')
    repo, issue, comment = match.groups()
    if int(issue) >= 2**63 or int(comment) >= 2**63:
        raise ValueError('GitHub issue/comment id out of range')
    root = f'<{repo}/issues/{issue}@github.com>'
    references = h.get('references', '').split()
    actor, recipient = h.get('x-github-sender', ''), h.get('x-github-recipient', '')
    owner, project = repo.split('/')
    list_id = f'{repo} <{project}.{owner}.github.com>'
    if (h.get('in-reply-to') != root or root not in references
            or h.get('list-id', '').lower() != list_id.lower()
            or not re.fullmatch(LOGIN, actor) or not re.fullmatch(LOGIN, recipient)):
        raise ValueError('inconsistent GitHub issue notification headers')
    return {'provider': 'github', 'repo': repo.lower(), 'issue': int(issue), 'comment_id': int(comment),
            'actor': actor, 'recipient': recipient.lower(), 'message_id': message,
            'url': f'https://github.com/{repo.lower()}/issues/{issue}#issuecomment-{comment}'}
