# encoding: utf-8
"""Address of a script public key, as the node itself derives it (HTND util/address.go and
txscript.ExtractScriptPubKeyAddress)."""

_CHARSET = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
_GENERATOR = (0x98f2bc8e61, 0x79b76d99e2, 0xf33e5fb3c4, 0xae2eabe2a8, 0x1e4f43e470)

# Address versions.
PUBKEY = 0x00
PUBKEY_ECDSA = 0x01
PUBKEY_HASH = 0x02
PUBKEY_HASH_ECDSA = 0x03
PUBKEY_HASH_MLDSA44 = 0x04
SCRIPT_HASH = 0x08

# Opcodes of the standard scripts.
_OP_DATA_32 = 0x20
_OP_DATA_33 = 0x21
_OP_DUP = 0x76
_OP_EQUAL = 0x87
_OP_EQUALVERIFY = 0x88
_OP_BLAKE2B = 0xaa
_OP_CHECKSIGMLDSA44 = 0xa6
_OP_CHECKSIGECDSA = 0xab
_OP_CHECKSIG = 0xac

_PUBKEY_HASH_VERSIONS = {
    _OP_CHECKSIG: PUBKEY_HASH,
    _OP_CHECKSIGECDSA: PUBKEY_HASH_ECDSA,
    _OP_CHECKSIGMLDSA44: PUBKEY_HASH_MLDSA44,
}

_NETWORK_PREFIXES = {
    "hoosat-mainnet": "hoosat",
    "hoosat-testnet": "hoosattest",
    "hoosat-devnet": "htndev",
    "hoosat-simnet": "hoosatsim",
}


def prefix_of_network(network):
    """Address prefix of a network name as the node reports it, or None when it is not known."""
    if network in _NETWORK_PREFIXES:
        return _NETWORK_PREFIXES[network]
    # A numbered testnet is named hoosat-testnet-<n>.
    if network and network.startswith("hoosat-testnet-"):
        return "hoosattest"
    return None


def _polymod(values):
    c = 1
    for d in values:
        c0 = c >> 35
        c = ((c & 0x07ffffffff) << 5) ^ d
        for i in range(5):
            if (c0 >> i) & 1:
                c ^= _GENERATOR[i]
    return c ^ 1


def _to_five_bits(data):
    acc = 0
    bits = 0
    out = []
    for byte in data:
        acc = (acc << 8) | byte
        bits += 8
        while bits >= 5:
            bits -= 5
            out.append((acc >> bits) & 0x1f)
    if bits:
        out.append((acc << (5 - bits)) & 0x1f)
    return out


def encode_address(prefix, version, payload):
    data = _to_five_bits(bytes([version]) + payload)
    checksum = _polymod([ord(c) & 0x1f for c in prefix] + [0] + data + [0] * 8)
    data += [(checksum >> (5 * (7 - i))) & 0x1f for i in range(8)]
    return prefix + ":" + "".join(_CHARSET[d] for d in data)


def script_to_address(script, script_version, prefix):
    """Address that a script public key pays to, or None when the script is not one of the
    standard forms that have an address."""
    if script_version != 0:
        return None
    n = len(script)
    # <pubkey> OP_CHECKSIG
    if n == 34 and script[0] == _OP_DATA_32 and script[33] == _OP_CHECKSIG:
        return encode_address(prefix, PUBKEY, script[1:33])
    # <pubkey> OP_CHECKSIGECDSA
    if n == 35 and script[0] == _OP_DATA_33 and script[34] == _OP_CHECKSIGECDSA:
        return encode_address(prefix, PUBKEY_ECDSA, script[1:34])
    # OP_DUP OP_BLAKE2B <pubkeyhash> OP_EQUALVERIFY <one of the three OP_CHECKSIG opcodes>
    if n == 37 and script[0] == _OP_DUP and script[1] == _OP_BLAKE2B and script[2] == _OP_DATA_32 \
            and script[35] == _OP_EQUALVERIFY and script[36] in _PUBKEY_HASH_VERSIONS:
        return encode_address(prefix, _PUBKEY_HASH_VERSIONS[script[36]], script[3:35])
    # OP_BLAKE2B <scripthash> OP_EQUAL
    if n == 35 and script[0] == _OP_BLAKE2B and script[1] == _OP_DATA_32 and script[34] == _OP_EQUAL:
        return encode_address(prefix, SCRIPT_HASH, script[2:34])
    return None
