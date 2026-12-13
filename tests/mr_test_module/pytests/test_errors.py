import unittest
import struct
from redis.exceptions import ResponseError

from common import MRTestDecorator, is_redis_version_is_lower_than, promote_internal_client_if_supported

@MRTestDecorator()
def testMRMapError(env, conn):
    for i in range(1000):
        conn.execute_command('set', 'key%d' % i, str(i))
    env.expect('lmrtest.maperror').equal([0, 1000])

@MRTestDecorator()
def testMRFilterError(env, conn):
    for i in range(1000):
        conn.execute_command('set', 'key%d' % i, str(i))
    env.expect('lmrtest.filtererror').equal([0, 1000])

@MRTestDecorator()
def testMRAccumulateError(env, conn):
    for i in range(1000):
        conn.execute_command('set', 'key%d' % i, str(i))
    env.expect('lmrtest.accumulatererror').equal([0, 1000])

@MRTestDecorator()
def testMRReadError(env, conn):
    env.expect('lmrtest.readerror').equal([0, env.shardsCount])

@MRTestDecorator()
def testInternalCommandFromScript(env, conn):
    env.expect('eval', "return redis.call('MRTESTS.NETWORKTEST')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.REFRESHCLUSTER')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.INNERCOMMUNICATION')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.HELLO')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.CLUSTERSET')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.CLUSTERSETFROMSHARD')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.INFOCLUSTER')", '0').error().contains('command is not allowed from script')
    env.expect('eval', "return redis.call('MRTESTS.FORCESHARDSCONNECTION')", '0').error().contains('command is not allowed from script')

@MRTestDecorator(skipClusterInitialisation=True)
def testMalformedExecutionDataDoesNotAbortRedis(env, conn):
    # Redis 8 marks the inter-shard command internal; older Redis releases
    # expose it as an ordinary module command.
    # Use a direct shard connection so redis-py does not try to route this
    # keyless internal command through the cluster router.
    conn = env.getConnection(shardId=1)
    promote_internal_client_if_supported(conn=conn)

    def pack_long(value):
        return struct.pack('@l', value)

    def pack_buffer(value):
        return pack_long(len(value)) + value

    execution_id = b'0' * (40 + struct.calcsize('@l'))
    empty_plan = pack_buffer(execution_id) + pack_long(100) + pack_long(0)

    def mapper_plan(args=None):
        return (pack_buffer(execution_id) + pack_long(100) + pack_long(1) +
                pack_long(1) + pack_long(1) + pack_buffer(b'TypeMapper\0') +
                pack_long(1 if args is not None else 0) +
                (pack_buffer(args) if args is not None else b''))

    malformed_payloads = (
        b'',
        struct.pack('@l', -1),
        empty_plan,
        mapper_plan(),         # typed mapper step without its required args
        mapper_plan(b'\xff'),  # invalid UTF-8
        mapper_plan(b'{'),      # invalid JSON
    )
    for message_id, payload in enumerate(malformed_payloads, start=1):
        try:
            conn.execute_command('MRTESTS.INNERCOMMUNICATION', 's', 'r', str(1 << 63), payload, str(message_id))
            env.assertTrue(False, message='malformed execution data should return an error')
        except ResponseError as error:
            env.assertIn('malformed execution data', str(error))
        env.assertTrue(conn.ping())

@MRTestDecorator(skipClusterInitialisation=True)
def testShortFormClusterSetWithoutSlotRangesApi(env, conn):
    # The short form of CLUSTERSET relies on RedisModule_GetClusterNodeSlotRanges
    # (redis/redis#14953). On Redis builds that don't export it, the command must
    # reply with an error -- so callers (e.g. DMC) can fall back to the long form --
    # instead of silently replying OK while leaving the cluster unconfigured.
    if not is_redis_version_is_lower_than('8.0.0'):
        # Newer builds may export the API, in which case the short form is accepted.
        # That path is covered end-to-end by RedisTimeSeries' flow tests.
        raise unittest.SkipTest()
    promote_internal_client_if_supported(env=env)
    env.expect('MRTESTS.CLUSTERSET').error().contains('Failed to set cluster topology')
    # Wrong arity is rejected up front, regardless of the API's availability.
    env.expect('MRTESTS.CLUSTERSET', 'AUTH').error().contains('Could not parse cluster set arguments')
