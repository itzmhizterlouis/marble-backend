import asyncio
import hashlib
import hmac
import json
import time

import pytest
from sqlalchemy import select
from test_api_flows import register, verify_and_connect

from app.config import get_settings
from app.database import SessionLocal
from app.models import User
from app.providers import UploadPostClient


@pytest.mark.parametrize('platform', ['x', 'linkedin'])
@pytest.mark.parametrize('event,status', [('social_account_connected','connected'),('social_account_disconnected','disconnected'),('social_account_reauth_required','expired')])
def test_all_platform_webhooks(client, monkeypatch, platform, event, status):
 email=f'{platform}-{status}@example.com'
 auth=register(client,email)
 asyncio.run(verify_and_connect(email,platforms=()))
 async def profile():
  async with SessionLocal() as db:
   return (await db.scalar(select(User).where(User.email==email))).upload_post_profile
 secret='connection-test-secret'
 monkeypatch.setattr(get_settings(),'upload_post_webhook_secret',secret)
 body=json.dumps({'event':event,'event_id':email,'profile_username':asyncio.run(profile()),'platform':platform}).encode()
 ts=str(int(time.time()))
 sig=hmac.new(secret.encode(),ts.encode()+b'.'+body,hashlib.sha256).hexdigest()
 r=client.post('/v1/webhooks/upload-post',content=body,headers={'X-Upload-Post-Signature':'sha256='+sig,'X-Upload-Post-Timestamp':ts})
 assert r.status_code==200
 rows=client.get('/v1/connections',headers={'Authorization':f"Bearer {auth['access_token']}"}).json()
 row=next(r for r in rows if r['platform']==platform)
 assert row['status']==status
 assert row['reauth_required']==(status=='expired')

@pytest.mark.parametrize('action',['authorize','manage'])
def test_connection_open_timeout(client,monkeypatch,action):
 import app.connections as connections
 auth=register(client,f'timeout-{action}@example.com')
 asyncio.run(verify_and_connect(f'timeout-{action}@example.com',platforms=()))
 monkeypatch.setattr(connections,'CONNECTION_OPEN_TIMEOUT_SECONDS',0.01,raising=False)
 async def slow(*args):
  await asyncio.sleep(1)
 monkeypatch.setattr(UploadPostClient,'get_profile',slow)
 monkeypatch.setattr(UploadPostClient,'connection_access_url',slow)
 r=client.post(f'/v1/connections/tiktok/{action}',headers={'Authorization':f"Bearer {auth['access_token']}"})
 assert r.status_code==504
 assert r.json()['code']=='connection_timeout'
