from flask import Flask, request, jsonify
import asyncio
import logging
import os
import threading
import time
from Crypto.Cipher import AES
from Crypto.Util.Padding import pad
import binascii
import aiohttp
import requests
import urllib3
import json
import like_pb2
import uid_generator_pb2
import visit_count_pb2
from google.protobuf.message import DecodeError
from collections import OrderedDict, Counter

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)s in %(name)s: %(message)s",
)

app = Flask(__name__)
app.logger.setLevel(logging.INFO)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Valid API keys
VALID_API_KEYS = {
    "UDIT"  # don't change warna api nhi chalega
}

# Like limit tracking
daily_limit = 220
used_count = 0

# Thread-safe token rotation & cooldown state
_token_lock = threading.Lock()
_token_cursor = {}      # region -> next index
_token_cooldown = {}    # (region, idx) -> monotonic timestamp until skip


def _extract_token(entry):
    if isinstance(entry, dict):
        return entry.get("token"), entry.get("x_ga_sv")
    return entry, None


def get_ordered_tokens(region, tokens, max_pick=None):
    if not tokens:
        return []
    now = time.monotonic()
    total = len(tokens)
    target = total if max_pick is None else min(total, max(1, max_pick))
    picked = []
    fallback = []

    with _token_lock:
        start = _token_cursor.get(region, 0) % total
        for offset in range(total):
            idx = (start + offset) % total
            tok, sv = _extract_token(tokens[idx])
            if not tok:
                continue
            item = (idx, tok, sv)
            if _token_cooldown.get((region, idx), 0.0) <= now:
                picked.append(item)
                if len(picked) >= target:
                    break
            else:
                fallback.append(item)

        advance = len(picked) if picked else 1
        _token_cursor[region] = (start + advance) % total

    return picked if picked else fallback[:target]


def mark_token_cooldown(region, idx, seconds=45.0):
    with _token_lock:
        _token_cooldown[(region, idx)] = time.monotonic() + seconds


def load_tokens(region):
    try:
        if region == "IND":
            path = os.path.join(BASE_DIR, "token_ind.json")
        elif region in {"BR", "US", "SAC", "NA"}:
            path = os.path.join(BASE_DIR, "token_br.json")
        else:
            path = os.path.join(BASE_DIR, "token_bd.json")

        with open(path, "r", encoding="utf-8") as f:
            tokens = json.load(f)

        if not isinstance(tokens, list) or not tokens:
            app.logger.error(f"No valid tokens in {path}")
            return None

        app.logger.info(f"Loaded {len(tokens)} tokens from {path} for region {region}")
        return tokens
    except Exception as e:
        app.logger.error(f"Error loading tokens for region {region}: {e}")
        return None


def build_headers(token: str, x_ga_sv: str | None = None, keep_alive: bool = True):
    headers = {
        "User-Agent": "UnityPlayer/2018.4.12f1 (UnityWebRequest/1.0, libcurl/8.5.0-DEV)",
        "Accept": "*/*",
        "Accept-Encoding": "gzip, deflate",
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/x-www-form-urlencoded",
        "Connection": "Keep-Alive" if keep_alive else "close",
        "X-Unity-Version": "2018.4.12f1",
        "X-GA": "v1 1",
        "ReleaseVersion": "OB56",
    }
    sv = x_ga_sv or os.getenv("X_GA_SV") or "1798052023"
    headers["X-GA-SV"] = str(sv)
    return headers


def encrypt_message(plaintext):
    try:
        key = b'4>!?DMF*4U+:T$.4'
        iv = b'tru1*eN!tIC.b}j~'
        cipher = AES.new(key, AES.MODE_CBC, iv)
        padded_message = pad(plaintext, AES.block_size)
        encrypted_message = cipher.encrypt(padded_message)
        return binascii.hexlify(encrypted_message).decode('utf-8')
    except Exception as e:
        app.logger.error(f"Error encrypting message: {e}")
        return None


def create_protobuf_message(user_id, region):
    try:
        message = like_pb2.like()
        message.uid = int(user_id)
        message.region = region
        return message.SerializeToString()
    except Exception as e:
        app.logger.error(f"Error creating protobuf message: {e}")
        return None


async def send_request(session, sem, edata, token, url, x_ga_sv=None, idx=0, region="IND"):
    async with sem:
        try:
            headers = build_headers(token, x_ga_sv=x_ga_sv, keep_alive=True)
            async with session.post(url, data=edata, headers=headers) as response:
                text = await response.text()
                if response.status != 200:
                    app.logger.info(
                        f"LikeProfile token #{idx} -> HTTP {response.status} | body={text[:140]!r}"
                    )
                if response.status == 429:
                    mark_token_cooldown(region, idx, seconds=60.0)
                elif response.status in (401, 403):
                    mark_token_cooldown(region, idx, seconds=300.0)
                elif response.status == 400 and "DAILY_LIKE_PROFILE_LIMIT" in text:
                    mark_token_cooldown(region, idx, seconds=3600.0)
                return response.status, text
        except Exception as e:
            app.logger.error(f"Exception in send_request token #{idx}: {e}")
            return None, None


async def send_all_tokens(uid, region, url, tokens, concurrency=24):
    try:
        protobuf_message = create_protobuf_message(uid, region)
        if protobuf_message is None:
            return []
        encrypted_uid = encrypt_message(protobuf_message)
        if encrypted_uid is None or not tokens:
            return []

        edata = bytes.fromhex(encrypted_uid)
        ordered = get_ordered_tokens(region, tokens, max_pick=len(tokens))

        timeout = aiohttp.ClientTimeout(total=25)
        connector = aiohttp.TCPConnector(ssl=False, limit=concurrency)
        sem = asyncio.Semaphore(concurrency)

        async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
            tasks = [
                send_request(session, sem, edata, tok, url, x_ga_sv=sv, idx=idx, region=region)
                for idx, tok, sv in ordered
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)

        stats = Counter()
        for item in results:
            if isinstance(item, tuple):
                stats[item[0]] += 1
            else:
                stats["exc"] += 1
        app.logger.info(f"Full pool summary ({region}, sent={len(ordered)}/{len(tokens)}): {dict(stats)}")
        return results
    except Exception as e:
        app.logger.error(f"Exception in send_all_tokens: {e}")
        return []


def create_protobuf(uid):
    try:
        message = uid_generator_pb2.uid_generator()
        message.saturn_ = int(uid)
        message.garena = 1
        return message.SerializeToString()
    except Exception as e:
        app.logger.error(f"Error creating uid protobuf: {e}")
        return None


def enc(uid):
    protobuf_data = create_protobuf(uid)
    if protobuf_data is None:
        return None
    return encrypt_message(protobuf_data)


def decode_info_protobuf(binary: bytes):
    if not binary:
        return None

    decoded = visit_count_pb2.Info()
    try:
        decoded.ParseFromString(binary)
        return decoded
    except DecodeError:
        text = binary.decode("utf-8", errors="ignore").strip()
        hex_clean = text.strip('"').strip()
        if (
            hex_clean
            and len(hex_clean) % 2 == 0
            and all(c in "0123456789abcdefABCDEF" for c in hex_clean)
        ):
            decoded = visit_count_pb2.Info()
            decoded.ParseFromString(bytes.fromhex(hex_clean))
            return decoded
        raise


def make_request(encrypt, region, tokens):
    response = None
    try:
        if region == "IND":
            url = "https://clientbp.freefireind.in/GetPlayerPersonalShow"
        elif region in {"BR", "US", "SAC", "NA"}:
            url = "https://client.us.freefiremobile.com/GetPlayerPersonalShow"
        else:
            url = "https://clientbp.ppmainecoonghj.com/GetPlayerPersonalShow"

        edata = bytes.fromhex(encrypt)
        token_list = tokens if isinstance(tokens, list) else [{"token": tokens}]
        ordered = get_ordered_tokens(region, token_list, max_pick=min(len(token_list), 15))

        for idx, token, sv in ordered:
            headers = build_headers(token, x_ga_sv=sv, keep_alive=False)
            for _attempt in range(2):
                try:
                    response = requests.post(
                        url, data=edata, headers=headers, verify=False, timeout=(8, 30)
                    )
                except requests.exceptions.ReadTimeout:
                    mark_token_cooldown(region, idx, seconds=30.0)
                    app.logger.warning(f"Read timeout token #{idx}, cooling down & rotating...")
                    break

                if response.status_code == 429:
                    retry_after = response.headers.get("Retry-After")
                    try:
                        cd = float(retry_after) if retry_after else 45.0
                    except ValueError:
                        cd = 45.0
                    mark_token_cooldown(region, idx, seconds=min(max(cd, 15.0), 120.0))
                    break

                if response.status_code in (401, 403):
                    mark_token_cooldown(region, idx, seconds=300.0)
                    break

                if response.status_code != 200:
                    app.logger.error(f"HTTP {response.status_code} from {url}: {response.text[:200]}")
                    return None

                app.logger.info(f"GetPlayerPersonalShow OK using token #{idx}")
                return decode_info_protobuf(response.content)

        app.logger.error(f"Failed across rotated tokens on {url}")
        return None
    except DecodeError as e:
        preview = response.content[:120] if response is not None else b""
        app.logger.error(f"DecodeError: {e} | raw_preview={preview!r}")
        return None
    except Exception as e:
        app.logger.error(f"Error in make_request: {e}")
        return None


@app.route("/favicon.ico")
def favicon():
    return "", 204


@app.route('/like', methods=['GET'])
def handle_requests():
    global used_count

    api_key = request.args.get("key")
    if api_key not in VALID_API_KEYS:
        result = OrderedDict([
            ("error", "Invalid or missing API key"),
            ("status", 3)
        ])
        return app.response_class(
            response=json.dumps(result, separators=(',', ':')),
            status=401,
            mimetype='application/json'
        )

    uid = request.args.get("uid")
    region = request.args.get("region", "").upper()
    if not uid or not region:
        return {"error": "UID and region are required"}, 400

    try:
        tokens = load_tokens(region)
        if not tokens:
            raise Exception("Failed to load tokens.")

        encrypted_uid = enc(uid)
        if encrypted_uid is None:
            raise Exception("Encryption of UID failed.")

        before = make_request(encrypted_uid, region, tokens)
        if before is None:
            raise Exception("Failed to get initial info (check token/endpoint/protobuf).")
        before_like = before.AccountInfo.Likes

        if region == "IND":
            url = "https://clientbp.freefireind.in/LikeProfile"
        elif region in {"BR", "US", "SAC", "NA"}:
            url = "https://client.us.freefiremobile.com/LikeProfile"
        else:
            url = "https://clientbp.ppmainecoonghj.com/LikeProfile"

        try:
            concurrency = int(request.args.get("concurrency", os.getenv("LIKE_CONCURRENCY", "24")))
            concurrency = max(1, min(concurrency, 64))
        except ValueError:
            concurrency = 24

        time.sleep(1.0)
        asyncio.run(send_all_tokens(uid, region, url, tokens, concurrency=concurrency))

        time.sleep(3.0)
        after = make_request(encrypted_uid, region, tokens)
        if after is None:
            raise Exception("Failed to get final info (check token/endpoint/protobuf).")

        after_like = after.AccountInfo.Likes
        like_given = after_like - before_like
        status = 1 if like_given > 0 else 2

        if status == 1:
            used_count += 1

        remaining = max(daily_limit - used_count, 0)

        result = OrderedDict([
            ("LikesGivenByAPI", like_given),
            ("LikesafterCommand", after_like),
            ("LikesbeforeCommand", before_like),
            ("PlayerNickname", after.AccountInfo.PlayerNickname),
            ("Level", after.AccountInfo.Levels),
            ("Region", after.AccountInfo.PlayerRegion),
            ("UID", after.AccountInfo.UID),
            ("status", status),
            ("daily_limit", daily_limit),
            ("used", used_count),
            ("remaining", remaining)
        ])

        return app.response_class(
            response=json.dumps(result, separators=(',', ':')),
            status=200,
            mimetype='application/json'
        )

    except Exception as e:
        app.logger.error(f"Error: {e}")
        return {"error": str(e)}, 500


@app.route('/remain', methods=['GET'])
def remain_info():
    remaining = max(daily_limit - used_count, 0)
    data = {
        "daily_limit": daily_limit,
        "remaining": remaining,
        "used": used_count,
        "reset_info": "4:00 AM IST"
    }
    return jsonify(data)


if __name__ == "__main__":
    port = int(os.getenv("PORT", "8018"))
    app.run(host="0.0.0.0", port=port)
