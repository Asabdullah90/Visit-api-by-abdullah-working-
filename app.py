from flask import Flask, jsonify
import aiohttp
import asyncio
import json
from byte import encrypt_api, Encrypt_ID
from visit_count_pb2 import Info

app = Flask(__name__)

# ---------------- TOKEN LOADER ----------------
def load_tokens(server_name):
    try:
        if server_name == "IND":
            path = "token_ind.json"
        elif server_name in {"BR", "US", "SAC", "NA"}:
            path = "token_br.json"
        else:
            path = "token_bd.json"

        with open(path, "r") as f:
            data = json.load(f)

        return [
            i["token"]
            for i in data
            if i.get("token") and i["token"] not in ("", "N/A")
        ]
    except Exception as e:
        app.logger.error(f"Token load error: {e}")
        return []

# ---------------- URL ----------------
def get_url(server_name):
    if server_name == "IND":
        return "https://client.ind.freefiremobile.com/GetPlayerPersonalShow"
    elif server_name in {"BR", "US", "SAC", "NA"}:
        return "https://client.us.freefiremobile.com/GetPlayerPersonalShow"
    return "https://clientbp.ggblueshark.com/GetPlayerPersonalShow"

# ---------------- PROTO PARSER ----------------
def parse_protobuf_response(raw):
    try:
        info = Info()
        info.ParseFromString(raw)
        acc = info.AccountInfo

        return {
            "uid": acc.UID,
            "nickname": acc.PlayerNickname,
            "likes": acc.Likes,
            "region": acc.PlayerRegion,
            "level": acc.Levels
        }
    except Exception as e:
        app.logger.error(f"Protobuf error: {e}")
        return None

# ---------------- VISIT ----------------
async def visit(session, url, token, data):
    headers = {
        "ReleaseVersion": "OB51",
        "X-GA": "v1 1",
        "Authorization": f"Bearer {token}",
        "Host": url.split("//")[1].split("/")[0],
    }
    try:
        async with session.post(url, headers=headers, data=data, ssl=False) as r:
            if r.status == 200:
                return True, await r.read()
    except:
        pass
    return False, None

# ---------------- MAIN WORKER ----------------
async def send_visits(tokens, uid, server, target=1000):
    url = get_url(server)

    connector = aiohttp.TCPConnector(limit=100)
    success = 0
    sent = 0
    player = None

    encrypted = encrypt_api("08" + Encrypt_ID(str(uid)) + "1801")
    payload = bytes.fromhex(encrypted)

    async with aiohttp.ClientSession(connector=connector) as session:
        while success < target:
            batch = min(200, target - success)

            tasks = [
                visit(
                    session,
                    url,
                    tokens[(sent + i) % len(tokens)],
                    payload
                )
                for i in range(batch)
            ]

            results = await asyncio.gather(*tasks)

            for ok, res in results:
                if ok:
                    success += 1
                    if not player and res:
                        player = parse_protobuf_response(res)

            sent += batch

    return success, sent, player

# ---------------- API ----------------
@app.route("/<string:server>/<int:uid>")
def api(server, uid):
    server = server.upper()
    tokens = load_tokens(server)

    if not tokens:
        return jsonify({"error": "No tokens"}), 500

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    success, sent, player = loop.run_until_complete(
        send_visits(tokens, uid, server, target=1000)
    )

    if not player:
        return jsonify({"error": "Player decode failed"}), 500

    return jsonify({
        "uid": player["uid"],
        "nickname": player["nickname"],
        "region": player["region"],
        "level": player["level"],
        "likes": player["likes"],
        "success": success,
        "fail": 1000 - success,
        "credit": "@STRIKERxSAGAR"
    })

# ---------------- RUN ----------------
if __name__ == "__main__":
    app.run("0.0.0.0", 5000)