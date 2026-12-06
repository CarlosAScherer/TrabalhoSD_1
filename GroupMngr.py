from xmlrpc.server import SimpleXMLRPCServer
import threading

from constMP import GROUPMNGR_RPC_PORT


membership = []


def registerPeer(ipAddress, port):
	membership.append((ipAddress, port))
	print('Registered peer: ', ipAddress, port)
	return 'Peer registered'


def getPeers():
	peers = [member[0] for member in membership]
	print('List of peers sent to comparison server: ', peers)
	return peers


def stopServer(server):
	print('Stopping.')
	threading.Thread(target=server.shutdown, daemon=True).start()
	return 'Stopping'


def main():
	server = SimpleXMLRPCServer(
		('0.0.0.0', GROUPMNGR_RPC_PORT), allow_none=True, logRequests=False
	)
	server.register_function(registerPeer, 'register_peer')
	server.register_function(getPeers, 'get_peers')
	server.register_function(lambda: stopServer(server), 'stop')
	server.serve_forever()


if __name__ == '__main__':
	main()
