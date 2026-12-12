"""Integration checks. Start the stack with docker compose up --build -d first."""
import os, time, uuid, unittest, requests

BASE=os.getenv('MOODLOG_URL','http://localhost:8080')
USER='22222222-2222-4222-8222-222222222222'
HEAD={'X-User-Id':USER}

class MoodLogFlowTests(unittest.TestCase):
    def test_gateway_health_and_happy_path(self):
        listing=requests.get(BASE+'/api/v1/entries',headers=HEAD,timeout=3)
        self.assertEqual(listing.status_code,200,listing.text)
        key=str(uuid.uuid4())
        goal=requests.post(BASE+'/api/v1/goals',headers={**HEAD,'Idempotency-Key':key},json={'title':'Тестовая цель','targetCount':1},timeout=5)
        self.assertEqual(goal.status_code,201,goal.text)
        entry_key=str(uuid.uuid4())
        entry=requests.post(BASE+'/api/v1/entries',headers={**HEAD,'Idempotency-Key':entry_key},json={'entryDate':time.strftime('%Y-%m-%d'),'mood':5,'note':'integration test'},timeout=5)
        self.assertEqual(entry.status_code,201,entry.text)
        # Same idempotency key returns the original response, not a second entry.
        repeated=requests.post(BASE+'/api/v1/entries',headers={**HEAD,'Idempotency-Key':entry_key},json={'entryDate':time.strftime('%Y-%m-%d'),'mood':5},timeout=5)
        self.assertEqual(repeated.status_code,201)
        self.assertEqual(repeated.json()['id'],entry.json()['id'])
        # Goal is updated asynchronously through the broker.
        goal_id=goal.json()['id']; updated=None
        for _ in range(20):
            updated=requests.get(BASE+f'/api/v1/goals/{goal_id}',headers=HEAD,timeout=3)
            if updated.ok and updated.json().get('currentCount',0)>=1: break
            time.sleep(.5)
        self.assertEqual(updated.status_code,200)
        self.assertGreaterEqual(updated.json()['currentCount'],1)
        analytics=requests.get(BASE+'/api/v1/analytics/summary',headers=HEAD,params={'from':time.strftime('%Y-%m-%d'),'to':time.strftime('%Y-%m-%d')},timeout=5)
        self.assertEqual(analytics.status_code,200,analytics.text)

    def test_compensation_after_entry_deletion(self):
        user=str(uuid.uuid4())
        headers={'X-User-Id':user}
        goal=requests.post(BASE+'/api/v1/goals',headers={**headers,'Idempotency-Key':str(uuid.uuid4())},json={'title':'Компенсация','targetCount':5},timeout=5)
        self.assertEqual(goal.status_code,201,goal.text)
        entry=requests.post(BASE+'/api/v1/entries',headers={**headers,'Idempotency-Key':str(uuid.uuid4())},json={'entryDate':time.strftime('%Y-%m-%d'),'mood':4},timeout=5)
        self.assertEqual(entry.status_code,201,entry.text)
        deleted=requests.delete(BASE+f"/api/v1/entries/{entry.json()['id']}",headers=headers,timeout=5)
        self.assertEqual(deleted.status_code,204)
        goal_id=goal.json()['id']; current=None
        for _ in range(20):
            current=requests.get(BASE+f'/api/v1/goals/{goal_id}',headers=headers,timeout=3)
            if current.ok and current.json().get('currentCount')==0: break
            time.sleep(.5)
        self.assertEqual(current.status_code,200)
        self.assertEqual(current.json()['currentCount'],0)

    def test_validation_error_uses_problem_details(self):
        response=requests.post(BASE+'/api/v1/entries',headers={**HEAD,'Idempotency-Key':str(uuid.uuid4())},json={'entryDate':time.strftime('%Y-%m-%d'),'mood':9},timeout=5)
        self.assertEqual(response.status_code,400)
        self.assertEqual(response.headers.get('Content-Type','').split(';')[0],'application/problem+json')

if __name__=='__main__': unittest.main()
