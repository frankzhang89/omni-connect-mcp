"""Opt-in MongoDB acceptance using the staged JAR and a unique disposable database."""

import os
import shutil
from urllib.parse import quote
from uuid import uuid4

from test_release import Child, RELEASE, ROOT


def main():
    if os.getenv('OMNI_MONGODB_ACCEPTANCE') != 'true':
        print('SKIP: OMNI_MONGODB_ACCEPTANCE=true is required')
        return
    user, password = os.environ['MONGODB_USERNAME'], os.environ['MONGODB_PASSWORD']
    database = 'omni_test_' + uuid4().hex
    credentials = dict(host='localhost', username=user, password=password, database=database)
    uri = (f"mongodb://{quote(user, safe='')}:{quote(password, safe='')}@localhost:27017/"
           f"{database}?authSource=admin")
    # The executable writes stdio logs next to the JAR. Keep the release directory pristine.
    runtime = ROOT / 'target/mongodb-stdio'
    runtime.mkdir(parents=True, exist_ok=True)
    jar = shutil.copy2(RELEASE / 'omni-connect-mcp.jar', runtime)
    command = ['java', '-jar', str(jar),
               '--spring.config.location=file:./application.yml',
               '--spring.ai.mcp.server.stdio=true', '--omni.mongodb.enabled=false',
               '--omni.mongodb.write.allow-drop-database=true',
               '--omni.mongodb.write.allow-drop-collection=true']
    child = Child(command, ROOT, os.environ.copy())

    def call(tool, fail=False, **args):
        reply = child.rpc('tools/call', dict(name='mongo_' + tool, arguments=args))
        assert bool(reply.get('isError')) == fail, (tool, reply)
        return reply['structuredContent']

    def tools():
        return {t['name'] for t in child.rpc('tools/list', {})['tools']}

    try:
        child.initialize()
        initial = tools()
        assert 'mongo_connect' in initial and 'mongo_find' not in initial
        call('connect', fail=True, host='localhost', username=user, password=uuid4().hex)
        assert tools() == initial
        active = call('connect', **credentials)
        assert len(active['tools']) == 21 and tools() == initial.union(active['tools'])
        call('list_databases')
        call('drop_database', fail=True, database=database, confirm='wrong-name')
        call('select_db', database=database + '_other')
        assert call('list_collections')['database'] == database + '_other'
        call('connect', uri=uri)
        call('connect', fail=True, host='localhost', username=user, password=uuid4().hex)
        assert call('list_collections')['database'] == database
        assert tools() == initial.union(active['tools'])
        collection = 'events'
        try:
            call('create_collection', collection=collection)
            doc = dict(_id={'$oid': '507f1f77bcf86cd799439011'}, amount={'$numberDecimal': '9.70'},
                       large={'$numberLong': '9223372036854775807'}, date={'$date': {'$numberLong': '1234'}},
                       nullable=None, nested={'items': ['a', None, False]}, binary={'$binary': {'base64': 'AQI=', 'subType': '00'}})
            inserted = call('insert', collection=collection, documents=[doc, {'_id': 'second'}])
            assert inserted['insertedCount'] == 2
            assert call('find', collection=collection, filter={'_id': doc['_id']})['documents'] == [doc]
            assert call('find', collection=collection, limit=1)['truncated']
            call('find', fail=True, collection=collection, limit=201)
            call('insert', fail=True, collection=collection, documents=[{}] * 101)
            call('update', fail=True, collection=collection, filter={'_id': {'$exists': True}},
                 update={'$set': {'flag': True}}, many=True)
            call('drop_index', fail=True, collection=collection, indexName='*', confirm=collection)
            call('select_db', fail=True, database='invalid/name')
            assert call('list_collections')['database'] == database
            info = call('inspect_collection', collection=collection, sampleSize=2)
            assert 'DECIMAL128' in info['inferredTypes']['amount']
            assert 'stats' in call('inspect_database')
            call('create_index', collection=collection, keys={'amount': 1}, indexName='amount_idx')
            assert len(call('list_indexes', collection=collection)['indexes']) == 2
            assert 'plan' in call('explain', collection=collection, hint={'amount': 1})
            call('drop_index', collection=collection, indexName='amount_idx')
            call('update', collection=collection, filter={'_id': 'second'},
                 update={'$set': {'tags': ['old']}})
            call('update', collection=collection, filter={'_id': 'second'},
                 update={'$set': {'tags.$[tag]': 'new'}}, arrayFilters=[{'tag': 'old'}])
            assert call('distinct', collection=collection, field='tags')['values'] == ['new']
            call('replace', collection=collection, filter={'_id': 'second'}, replacement={'v': 1})
            call('update', collection=collection, filter={'_id': 'third'}, upsert=True,
                 update={'$set': {'v': 2}})
            assert call('update', collection=collection, many=True, filter={'v': {'$gte': 1}},
                        update={'$inc': {'v': 1}})['modifiedCount'] == 2
            assert call('count', collection=collection)['count'] == 3
            pipeline = [{'$match': {'v': {'$gt': 1}}}, {'$group': {'_id': None, 'v': {'$sum': '$v'}}}]
            assert call('aggregate', collection=collection, pipeline=pipeline)['documents'][0]['v'] == {'$numberInt': '5'}
            call('aggregate', fail=True, collection=collection, pipeline=[{'$out': 'other'}])
            call('delete', fail=True, collection=collection, filter={}, many=True, confirmAll=True)
            partial = call('insert', fail=True, collection=collection, documents=[{'_id': 'prefix'}, doc])
            assert partial['insertedCount'] == 1 and partial['errors'][0]['index'] == 1
            assert call('delete', collection=collection, filter={'v': {'$gt': 1}}, many=True)['deletedCount'] == 2
            call('rename_collection', collection=collection, newName='renamed')
            call('drop_collection', collection='renamed', confirm='renamed')
        finally:
            # Only the generated database may be dropped, regardless of the shared selection.
            call('drop_database', database=database, confirm=database)
            assert call('list_collections', database=database)['collections'] == []
        child.finish()
        print('PASS MongoDB stdio: activation, replacement, BSON, CRUD, indexes, aggregation and cleanup')
    finally:
        child.cleanup()


if __name__ == '__main__':
    main()
