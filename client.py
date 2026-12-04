import socket

SUPPORTED_QUERIES = [
    "What is the average moisture inside our kitchen fridges in the past hours, week and month?",
    "What is the average water consumption per cycle across our smart dishwashers in the past hour, week and month?",
    "Which house consumed more electricity in the past 24 hours, and by how much?",
]


def normalize(text):
    """Ignore capitalization and extra spaces when matching a question."""
    return " ".join(text.casefold().split())


def main():
    ip = input("Enter the server IP address: ").strip()
    port_text = input("Enter the server port number: ").strip()

    try:
        port = int(port_text)
        if not 1 <= port <= 65535:
            raise ValueError
    except ValueError:
        print("Error: invalid port number. Enter a number from 1 to 65535.")
        return

    try:
        socket.inet_aton(ip)
    except OSError:
        print("Error: invalid IP address.")
        return

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(10)

    try:
        sock.connect((ip, port))
    except (socket.timeout, ConnectionRefusedError, OSError) as error:
        print(f"Error: could not connect to {ip}:{port} ({error})")
        sock.close()
        return

    sock.settimeout(None)

    print("\nConnected. Enter one of these questions, or type 'quit':")
    for query in SUPPORTED_QUERIES:
        print(f"- {query}")

    try:
        while True:
            message = input("\nQuestion: ").strip()

            if message.casefold() == "quit":
                break

            if not message:
                continue

            # Only send an assignment-supported question to the server.
            if normalize(message) not in {
                normalize(query) for query in SUPPORTED_QUERIES
            }:
                print(
                    "Sorry, this query cannot be processed. "
                    "Please try one of the supported queries."
                )
                continue

            try:
                sock.sendall(message.encode("utf-8"))
                reply = sock.recv(4096)

                if not reply:
                    print("Server closed the connection.")
                    break

                print(f"Server reply: {reply.decode('utf-8', errors='replace')}")
            except OSError as error:
                print(f"Communication error: {error}")
                break

    except KeyboardInterrupt:
        print("\nClosing the client.")
    finally:
        sock.close()
        print("Connection closed.")


if __name__ == "__main__":
    main()