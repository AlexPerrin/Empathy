"""Pilot app (PLAN.md §2.6): sign in, consent, weekly self-report, withdrawal, witness requests.

Dev:  PILOT_SECRET_KEY=dev flask --app empathy.pilot run --port 8001   (open http://127.0.0.1:8001)
Prod: gunicorn -b 0.0.0.0:8001 --workers 1 --threads 8 empathy.pilot:app   (behind HTTPS at PILOT_HOSTNAME)
"""

import logging
import os
import re
import secrets
from datetime import UTC, datetime

from atproto import Client, OAuthClient
from atproto_oauth.exceptions import OAuthError
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template_string,
    request,
    session,
)

from empathy.db import connect, pilot_over
from empathy.ingest import POST

log = logging.getLogger("pilot")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)  # its INFO lines contain users' DIDs

HOSTNAME = os.environ.get("PILOT_HOSTNAME")  # unset: local development
ORIGIN = f"https://{HOSTNAME}" if HOSTNAME else "http://127.0.0.1:8001"
PUBLISHER_DID = os.environ["FEEDGEN_PUBLISHER_DID"]
FEED_LINK = f"https://bsky.app/profile/{PUBLISHER_DID}/feed/pilot"
POST_LINK = re.compile(r"https://bsky\.app/profile/[^/\s]+/post/([A-Za-z0-9._:~-]+)/?(?:[?#].*)?")

app = Flask(__name__)
app.config.update(SECRET_KEY=os.environ["PILOT_SECRET_KEY"], SESSION_COOKIE_SECURE=bool(HOSTNAME),
                  SESSION_COOKIE_SAMESITE="Lax", MAX_CONTENT_LENGTH=16_384)

# Sign-in only proves who someone is: the smallest scope, and the tokens are revoked right after.
# shortcut: pending sign-ins live in this process, so run one worker; move to Postgres to scale out
CALLBACK = f"{ORIGIN}/oauth/callback"
oauth = (OAuthClient.public(f"{ORIGIN}/oauth/client-metadata.json", CALLBACK, "atproto",
                            {"client_name": "Empathy pilot", "client_uri": ORIGIN})
         if HOSTNAME else OAuthClient.loopback(CALLBACK))
appview = Client("https://public.api.bsky.app")


def prompt_id() -> str:
    """One prompt per ISO week."""
    return f"understand-{datetime.now(UTC):%G-W%V}"


PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Empathy pilot</title>
<style>body{font:1.05rem/1.5 system-ui;max-width:38rem;margin:2rem auto;padding:0 1rem}
:root{color-scheme:light dark} label{display:block;margin:.4rem 0} button,input{font:inherit}</style>
</head><body><main>
<h1>Empathy pilot</h1>
{% for m in get_flashed_messages() %}<p role="status"><strong>{{ m }}</strong></p>{% endfor %}
{% if not did %}
<p>Empathy is testing whether a feed can help people understand each other. Sign in with your
Bluesky account to read what taking part means, or to ask for a witness label on your own post.
Signing in only tells us which account is yours; it gives us no access to it.</p>
<form method="post" action="/login">
  <label for="handle">Your handle</label>
  <input id="handle" name="handle" placeholder="you.bsky.social" autocomplete="username" required>
  <button>Sign in</button>
</form>
{% else %}
{% if over and not joined %}<p>The pilot has ended.</p>
{% elif not joined %}
<h2>Take part?</h2>
<p>You will get a feed called Pilot. It shows either posts valued across different communities, or
posts from people you follow, newest first. Which one you get is decided once, and we won't tell
you until the pilot is over.</p>
<h3>What we record</h3>
<ul>
  <li>Your account identifier (DID) and when you agreed.</li>
  <li>Each time you load the Pilot feed: the time, the version you got and the posts it showed.</li>
  <li>Your answers to one short question a week. They are stored under a random code, not your name.</li>
</ul>
<p>We also copy your public likes, reposts and replies to other people while the pilot runs, and note
whether you were answered and whether the author is in a different community from yours, as estimated
from public interactions. This shows whether the two versions lead to different conversations. We only
publish totals for each group.</p>
<h3>How long</h3>
<p>30 days after the pilot ends we delete your identifier, your feed records and the copies of your
interactions. Your answers stay, but can no longer be traced to you.</p>
<h3>Stopping</h3>
<p>You can leave here at any time. That deletes your identifier, your feed records, the copies of
your interactions and the link between you and your answers. The answers stay, but can no longer be traced to you.</p>
<form method="post" action="/consent">
  <label><input type="checkbox" name="agree" value="yes" required>
    I am 18 or older, I have read this, and I agree to take part.</label>
  <button>Join the pilot</button>
</form>
{% else %}
{% if over %}<p>The pilot has ended. Thank you for taking part. Your data will be deleted within
30 days of the end; you can also delete it now.</p>{% else %}
<p>You are taking part. <a href="{{ feed_link }}">Open the Pilot feed</a> and pin it in Bluesky.</p>
<h2>This week's question</h2>
{% if answered %}<p>Thanks, you have answered. A new question opens on Monday.</p>{% else %}
<form method="post" action="/report">
  <fieldset><legend>Did something in your Pilot feed help you understand someone this week?</legend>
  {% for text in ["Not at all", "A little", "Somewhat", "Quite a bit", "Very much"] %}
  <label><input type="radio" name="answer" value="{{ loop.index }}" required> {{ text }}</label>
  {% endfor %}</fieldset>
  <button>Send</button>
</form>{% endif %}
{% endif %}
<h2>Leave the pilot</h2>
<p>This deletes your identifier, your feed records, the copies of your interactions and the link to
your answers. It can't be undone.</p>
<form method="post" action="/withdraw"><button>Leave and delete my data</button></form>
{% endif %}
<h2>Witness label</h2>
<p>If a post of yours documents violence, disaster or suffering first-hand, you can ask us to label
it. The label is public: it warns people before they see the media, and keeps the post out of our ranking.</p>
<form method="post" action="/witness">
  <label for="link">Link to your post</label>
  <input id="link" name="link" type="url" placeholder="https://bsky.app/profile/…/post/…" required>
  <button>Ask for the label</button>
</form>
<form method="post" action="/logout"><p>Signed in as {{ did }}. <button>Sign out</button></p></form>
{% endif %}
</main></body></html>"""


@app.before_request
def same_origin_posts():
    # Browsers send Origin on every POST; this stops other sites submitting our forms.
    if request.method == "POST" and request.headers.get("Origin") != ORIGIN:
        abort(403)


def signed_in() -> str:
    return session.get("did") or abort(401)


def back(message: str):
    flash(message)
    return redirect("/", 303)


@app.get("/")
def home():
    did, row = session.get("did"), None
    if did:
        with connect() as conn:
            row = conn.execute(
                "SELECT EXISTS (SELECT 1 FROM self_reports r WHERE r.pseudonym = p.pseudonym "
                "AND r.prompt_id = %s) FROM pilot_participants p WHERE p.did = %s",
                (prompt_id(), did)).fetchone()
    return render_template_string(PAGE, did=did, joined=row is not None, answered=row and row[0],
                                  feed_link=FEED_LINK, over=pilot_over())


@app.get("/oauth/client-metadata.json")
def client_metadata():
    return jsonify(oauth.client_metadata)


@app.post("/login")
def login():
    state = session["oauth_state"] = secrets.token_urlsafe(16)
    try:
        return redirect(oauth.authorize(request.form["handle"].strip().lstrip("@"), state=state), 303)
    except (OAuthError, ValueError) as e:
        log.info("sign-in could not start: %s", e)
        return back("We couldn't start the sign-in. Check your handle and try again.")


@app.get("/oauth/callback")
def callback():
    expected = session.pop("oauth_state", None)
    try:
        result = oauth.callback(request.args)
    except OAuthError as e:
        log.info("sign-in failed: %s", e)
        return back("Sign-in was cancelled or failed. Please try again.")
    did = result.session.did
    try:
        result.session.revoke()
    except OAuthError:
        log.warning("could not revoke a sign-in token; it expires by itself")
    # The sign-in must have started in this browser, or a link could sign you in as someone else.
    if not expected or result.app_state != expected:
        return back("Sign-in was cancelled or failed. Please try again.")
    session.clear()
    session["did"] = did
    return redirect("/", 303)


@app.post("/logout")
def logout():
    session.clear()
    return redirect("/", 303)


@app.post("/consent")
def consent():
    did = signed_in()
    if pilot_over():
        return back("The pilot has ended.")
    if request.form.get("agree") != "yes":
        return back("Please tick the box if you want to take part.")
    with connect() as conn:
        conn.execute("INSERT INTO pilot_participants (did) VALUES (%s) ON CONFLICT DO NOTHING", (did,))
    return back("Welcome to the pilot.")


@app.post("/report")
def report():
    did = signed_in()
    answer = request.form.get("answer", type=int)
    if pilot_over():
        return back("The pilot has ended.")
    if answer not in range(1, 6):
        abort(400)
    with connect() as conn:  # inserts nothing for someone who is not taking part
        conn.execute("INSERT INTO self_reports (pseudonym, prompt_id, answer) "
                     "SELECT pseudonym, %s, %s FROM pilot_participants WHERE did = %s "
                     "ON CONFLICT DO NOTHING", (prompt_id(), answer, did))
    return redirect("/", 303)


@app.post("/withdraw")
def withdraw():
    did = signed_in()
    with connect() as conn:  # feed_requests cascade
        conn.execute("DELETE FROM pilot_participants WHERE did = %s", (did,))
    return back("You have left the pilot and your data is deleted.")


@app.post("/witness")
def witness():
    did = signed_in()
    if not (m := POST_LINK.fullmatch(request.form.get("link", "").strip())):
        return back("That doesn't look like a link to a Bluesky post.")
    # Built from the signed-in DID, so nobody can request a label on someone else's post.
    uri = f"at://{did}/{POST}/{m[1]}"
    posts = appview.app.bsky.feed.get_posts({"uris": [uri]}).posts
    if not posts:
        return back("We couldn't find that post on your account.")
    with connect() as conn:
        conn.execute("INSERT INTO witness_requests (uri, cid) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                     (uri, posts[0].cid))
    return back("Thanks. We have your request, and the label should appear soon.")
