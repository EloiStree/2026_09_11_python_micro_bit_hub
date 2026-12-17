import socket
import time


DESTINATION = ("127.0.0.1", 2511)
MESSAGE_light_red_on = b"R\n"
MESSAGE_light_red_off = b"r\n"
MESSAGE_motor_forward = b"8\n"
MESSAGE_motor_stop = b"5\n"
MESSAGE_motor_backward = b"2\n"
INTERVAL = 2


sock_bridge = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)


def send_message( message):
	print(f"Sending message: {message}")
	sock_bridge.sendto(message, DESTINATION)

    

def main():
	send_message(MESSAGE_motor_stop)
	time.sleep(4)
	with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
		sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
		try:
			while True:
				# send_message(MESSAGE_light_red_on)
				# time.sleep(INTERVAL)
				# send_message(MESSAGE_light_red_off)
				# time.sleep(INTERVAL)
				# send_message(MESSAGE_motor_forward)
				# time.sleep(INTERVAL)
				# send_message(MESSAGE_motor_stop)
				# time.sleep(INTERVAL)
				# send_message(MESSAGE_motor_backward)
				# time.sleep(INTERVAL)
				
                #read input to send
				user_input = input("Enter message to send: ")
				if user_input:
					send_message(user_input.encode() + b"\n")

		except KeyboardInterrupt:
			pass


if __name__ == "__main__":
	main()
