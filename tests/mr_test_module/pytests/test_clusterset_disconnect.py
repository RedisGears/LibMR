"""MOD-21960: queued topology requests must be freed after client disconnect.

Valgrind detects the leaked context, argv array and held strings on an unfixed
build. The gate makes the disconnect happen before unblock without a timing race.
"""
import time

import redis
from common import MRTestDecorator, TimeLimit, promote_internal_client_if_supported


def _wait_for(predicate):
    with TimeLimit(10):
        while not predicate():
            time.sleep(0.01)


def _disconnect_queued(env, admin, command, args):
    pool = redis.ConnectionPool(
        connection_class=admin.connection_pool.connection_class,
        **admin.connection_pool.connection_kwargs)
    caller = redis.Redis(connection_pool=pool, single_connection_client=True)
    try:
        promote_internal_client_if_supported(conn=caller)
        client_id = str(caller.client_id())
        env.assertEqual(admin.execute_command('LMRTEST.PAUSEEVENTLOOP'), 'OK')
        try:
            _wait_for(lambda: admin.execute_command('LMRTEST.EVENTLOOPGATE') == 2)
            caller.connection.send_command(command, *args)
            _wait_for(lambda: any('b' in c['flags']
                                 for c in admin.client_list(client_id=[client_id])))
            env.assertEqual(admin.execute_command('CLIENT', 'KILL', 'ID', client_id), 1)
            env.assertEqual(admin.client_list(client_id=[client_id]), [])
            # The task is still queued after Redis has freed the calling client.
            env.assertEqual(admin.execute_command('LMRTEST.EVENTLOOPGATE'), 2)
        finally:
            env.assertEqual(admin.execute_command('LMRTEST.RESUMEEVENTLOOP'), 'OK')
        # Drain the event loop and Redis's unblock queue before the next case.
        env.assertEqual(admin.execute_command('MRTESTS.REFRESHCLUSTER'), 'OK')
        _wait_for(lambda: admin.info('clients')['blocked_clients'] == 0)
    finally:
        caller.close()
        pool.disconnect()


@MRTestDecorator(skipOnCluster=True)
def testClusterSetDisconnectedCaller(env, conn):
    admin = env.getConnection()
    promote_internal_client_if_supported(conn=admin)
    port = admin.connection_pool.connection_kwargs['port']
    topology = ['unused'] * 5 + [
        '1', 'RANGES', '1', 'SHARD', '1', 'SLOTRANGE', '0', '16383',
        'ADDR', f'password@127.0.0.1:{port}', 'MASTER']
    for command in ('MRTESTS.CLUSTERSET', 'MRTESTS.CLUSTERSETFROMSHARD'):
        # The connected-client reply path must still work and free exactly once.
        env.assertEqual(admin.execute_command(command, *topology), 'OK')
        _disconnect_queued(env, admin, command, topology)
        # Also cover the one-argument request from the original sanitizer report.
        _disconnect_queued(env, admin, command, [])
        env.assertEqual(admin.execute_command(command, *topology), 'OK')
    env.assertTrue(admin.ping())
