from controller.app import app
from config.config import HOST, PORT, DEBUG_MODE

if __name__ == "__main__":
    app.run(host=HOST, port=PORT, debug=DEBUG_MODE)
