#!/usr/bin/env python3
"""WeChat ingest without encryption: plaintext databases, decrypt_to replaced by a copy.

Covers appmsg type 74 (a file still uploading): it is stored as [文件] with a file: ref, rows stored by an older
version get the ref on the next ingest (RES_VERSION backfill), and a row WeChat rewrites in place is picked up.

Run from the repo root:  python tests/ingest_test.py
"""
import hashlib, os, shutil, sqlite3, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
TMP = tempfile.mkdtemp(prefix='wxb_ingest_')
XW = os.path.join(TMP, 'xwechat_files')
ACC = os.path.join(XW, 'wxid_test0001_ab12')
STORE = os.path.join(ACC, 'db_storage')
os.environ.update(VAR=os.path.join(TMP, 'var'), WORK=os.path.join(TMP, 'work'), WECHAT_DIR=XW)
for d in (os.environ['VAR'], STORE + '/message', STORE + '/contact'):
    os.makedirs(d, exist_ok=True)
sys.path.insert(0, os.path.join(HERE, '..', 'content'))

import ctx, wxdb, wechat  # noqa: E402

wxdb.decrypt_to = lambda src, key, dst: shutil.copyfile(src, dst)


class FakeKeys:
    state = 'ok'

    def key_for(self, path):
        return b'k' * 32


CHAT = 'chat1@chatroom'
T = 'Msg_' + hashlib.md5(CHAT.encode()).hexdigest()
NOW = int(time.time())


def appmsg(typ, title):
    return f'wxid_friend1:\n<msg><appmsg><title>{title}</title><type>{typ}</type></appmsg></msg>'


def setup():
    c = sqlite3.connect(STORE + '/contact/contact.db')
    c.executescript('create table contact(username text, remark text, nick_name text, alias text, local_type int);'
                    'create table stranger(username text, nick_name text);'
                    f'insert into contact values ("wxid_friend1", "", "朋友", NULL, 1), ("{CHAT}", "", "群", NULL, 2);')
    c.commit(); c.close()
    m = sqlite3.connect(STORE + '/message/message_0.db')
    m.executescript('create table Name2Id(rowid integer primary key, user_name text);'
                    f'insert into Name2Id values (10, "{CHAT}"), (11, "wxid_friend1");'
                    f'create table {T}(local_id integer primary key, server_id int, local_type int, real_sender_id int, '
                    'create_time int, message_content blob, packed_info_data blob);')
    m.executemany(f'insert into {T} values (?,?,?,?,?,?,null)', [
        (1, 101, 49, 11, NOW - 9 * 86400, appmsg(74, 'old.pdf')),     # history, outside the rescan window
        (2, 102, 49, 11, NOW - 300, appmsg(6, 'done.pdf')),
        (3, 103, 49, 11, NOW - 200, appmsg(74, 'index.html')),
    ])
    m.commit(); m.close()


def rows():
    c = ctx.db()
    out = {r['local_id']: (r['text'], r['res']) for r in c.execute('select local_id, text, res from msgs where chat=?', (CHAT,))}
    c.close()
    return out


def test_render_74():
    who, text, res = wechat.render(49, appmsg(74, 'index.html').encode(), True)
    assert who == 'wxid_friend1' and text == '[文件] index.html' and res == 'file:index.html', (who, text, res)
    assert wechat.render(49, appmsg(6, 'a.pdf').encode(), True)[1:] == ('[文件] a.pdf', 'file:a.pdf')
    assert wechat.render(49, appmsg(5, 'link').encode(), True)[2] is None
    print('render type 74 OK')


def test_ingest():
    ctx.init_store()
    K = FakeKeys()
    assert wechat.ingest(K) == 3
    r = rows()
    assert r[3] == ('[文件] index.html', 'file:index.html'), r
    assert r[1] == ('[文件] old.pdf', 'file:old.pdf'), r
    print('fresh ingest OK')

    # rows stored by a version before the fix: "[74] …" with no media ref
    c = ctx.db()
    c.execute("update msgs set text='[74] '||substr(text, 6), res=null where chat=? and local_id in (1, 3)", (CHAT,))
    c.execute("update kv set v='1' where k='res_version'")
    c.commit(); c.close()
    wechat.ingest(K)
    r = rows()
    assert r[1] == ('[文件] old.pdf', 'file:old.pdf') and r[3] == ('[文件] index.html', 'file:index.html'), r
    assert ctx.kv_get('res_version') == wechat.RES_VERSION
    print('backfill of old [74] rows OK')

    # WeChat rewrites a recent row in place (same local_id); a new row arrives so the ingest runs
    m = sqlite3.connect(STORE + '/message/message_0.db')
    m.execute(f'update {T} set message_content=? where local_id=3', (appmsg(6, 'index-v2.html'),))
    m.execute(f'update {T} set message_content=? where local_id=1', (appmsg(6, 'old-v2.pdf'),))
    m.execute(f'insert into {T} values (4, 104, 1, 11, ?, ?, null)', (NOW, 'wxid_friend1:\n好的'))
    m.commit(); m.close()
    assert wechat.ingest(K) == 1
    r = rows()
    assert r[3] == ('[文件] index-v2.html', 'file:index-v2.html'), r
    assert r[1] == ('[文件] old.pdf', 'file:old.pdf'), r        # older than a day: left alone
    assert r[4][0] == '好的', r
    print('in-place rewrite of a recent row OK')


def _make_shard(name, items):
    m = sqlite3.connect(STORE + '/message/' + name)
    m.executescript('create table Name2Id(rowid integer primary key, user_name text);'
                    f'insert into Name2Id values (10, "{CHAT}"), (11, "wxid_friend1");'
                    f'create table {T}(local_id integer primary key, server_id int, local_type int, real_sender_id int, '
                    'create_time int, message_content blob, packed_info_data blob);')
    m.executemany(f'insert into {T} values (?,?,?,?,?,?,null)', items)
    m.commit(); m.close()


def test_multi_shard():
    K = FakeKeys()
    # Simulate a pre-shard upgrade: chat_shards is empty, and message_1.db row lid=5 was already stored under raw local_id=5.
    c = ctx.db()
    c.execute('delete from chat_shards')
    c.execute('insert into msgs(chat, local_id, server_id, ts, type, sender, text, res, backfill) values(?,?,?,?,1,?,?,null,0)',
              (CHAT, 5, 205, NOW - 50, '朋友', 'pre-existing shard1'))
    c.execute('update chats set last_local=5 where chat=?', (CHAT,))
    c.commit(); c.close()

    # message_1.db has colliding local_ids 1..2 (historical) plus lid=5 (already in brief.db under raw local_id=5)
    _make_shard('message_1.db', [
        (1, 201, 1, 11, NOW - 5000, 'wxid_friend1:\nshard1-old-1'),
        (2, 202, 1, 11, NOW - 4000, 'wxid_friend1:\nshard1-old-2'),
        (5, 205, 1, 11, NOW - 50, 'wxid_friend1:\npre-existing shard1'),
    ])
    # message_2.db has colliding local_id=1 with a brand-new message (ts > prev_global_ts)
    _make_shard('message_2.db', [
        (1, 301, 1, 11, NOW + 10, 'wxid_friend1:\nshard2-new-1'),
    ])
    # message_10.db verifies numeric shard ordering (10 > 2)
    _make_shard('message_10.db', [
        (1, 1001, 1, 11, NOW + 20, 'wxid_friend1:\nshard10-new-1'),
    ])

    n = wechat.ingest(K)
    assert n == 4, f'expected 4 newly inserted rows (no duplicates), got {n}'

    c = ctx.db()
    all_rows = list(c.execute('select local_id, server_id, text, backfill from msgs where chat=? order by id', (CHAT,)))
    sids = [r['server_id'] for r in all_rows]
    assert len(sids) == len(set(sids)), f'duplicate server_ids after upgrade: {sids}'
    by_sid = {r['server_id']: (r['local_id'], r['text'], r['backfill']) for r in all_rows}
    # Historical rows from message_1.db are marked backfill=1 so after_id is not flooded
    assert by_sid[201] == ((1 << 32) | 1, 'shard1-old-1', 1), by_sid[201]
    assert by_sid[202] == ((1 << 32) | 2, 'shard1-old-2', 1), by_sid[202]
    # Pre-existing shard1 row lid=5 was re-keyed in place (not duplicated)
    assert by_sid[205] == ((1 << 32) | 5, 'pre-existing shard1', 0), by_sid[205]
    # New rows from message_2.db and message_10.db have backfill=0
    assert by_sid[301] == ((2 << 32) | 1, 'shard2-new-1', 0), by_sid[301]
    assert by_sid[1001] == ((10 << 32) | 1, 'shard10-new-1', 0), by_sid[1001]
    c.close()

    # Subsequent message_0.db row lid=5 must NOT be skipped even though chats.last_local was 5 before upgrade
    m = sqlite3.connect(STORE + '/message/message_0.db')
    m.execute(f'insert into {T} values (5, 105, 1, 11, ?, ?, null)', (NOW + 30, 'wxid_friend1:\nshard0-lid5'))
    m.commit(); m.close()
    assert wechat.ingest(K) == 1
    assert rows()[5][0] == 'shard0-lid5'
    # Re-ingesting with no changes inserts nothing
    assert wechat.ingest(K) == 0
    print('multi-shard + upgrade dedupe + backfill OK')


if __name__ == '__main__':
    try:
        setup()
        test_render_74()
        test_ingest()
        test_multi_shard()
        print('ALL INGEST CHECKS PASSED')
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
