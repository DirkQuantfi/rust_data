# BV_Rust

BV_Rust is a Rust-based trading bot that connects to Binance and Bitvavo to calculate theoretical prices and manage market-making strategies.

---

## Prerequisites

- AWS EC2 instance (Amazon Linux)
- Git installed on your EC2 instance
- API keys for Bitvavo (if you plan to send orders)


## How to Setup on AWS EC2

1. **Connect to your EC2 instance**

ssh ec2-user@<your-ec2-ip>

Clone the repository

git clone https://github.com/DirkQuantfi/bv_rust.git
cd bv_rust


2. **Install Rust**

curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source $HOME/.cargo/env


3. **Build the binary**

cargo build --release


4. **Run the binary**

./target/release/bv_rust


Run the binary on the AWS EC2 server (as ec2-user) because it connects to exchanges and relies on your server environment.
