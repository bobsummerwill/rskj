/*
 * This file is part of RskJ
 * Copyright (C) 2018 RSK Labs Ltd.
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Lesser General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU Lesser General Public License for more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */

package co.rsk.peg.federation;

import co.rsk.bitcoinj.core.BtcECKey;
import co.rsk.util.StringUtils;
import org.ethereum.crypto.ECKey;
import org.ethereum.util.ByteUtil;
import org.ethereum.util.RLP;
import org.ethereum.util.RLPList;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Immutable representation of an RSK Federation member.
 *
 * It's composed of three public keys: one for the RSK network, one for the
 * BTC network and one called MST of yet undefined usage.
 *
 * @author Ariel Mendelzon
 */
public final class FederationMember {
    public static final FederationMemberPubKeysComparator BTC_RSK_MST_PUBKEYS_COMPARATOR = new FederationMemberPubKeysComparator();
    private static final int KEYS_QUANTITY = 3;
    private static final int BTC_KEY_INDEX = 0;
    private static final int RSK_KEY_INDEX = 1;
    private static final int MST_KEY_INDEX = 2;
    private final BtcECKey btcPublicKey;
    private final ECKey rskPublicKey;
    private final ECKey mstPublicKey;
    private final byte[] btcPublicKeyCompressedBytes;
    private final byte[] rskPublicKeyCompressedBytes;
    private final byte[] rskPublicKeyUncompressedBytes;
    private final byte[] mstPublicKeyCompressedBytes;
    private final byte[] mstPublicKeyUncompressedBytes;

    public FederationMember(BtcECKey btcPublicKey, ECKey rskPublicKey, ECKey mstPublicKey) {
        // Copy public keys to ensure effective immutability
        // Make sure we always use compressed versions of public keys
        this.btcPublicKey = btcPublicKey.isCompressed()
            ? BtcECKey.fromPublicOnly(btcPublicKey.getPubKeyPoint())
            : BtcECKey.fromPublicOnly(btcPublicKey.getPubKeyPoint().getEncoded(true));
        this.rskPublicKey = ECKey.fromPublicOnly(rskPublicKey.getPubKeyPoint());
        this.mstPublicKey = ECKey.fromPublicOnly(mstPublicKey.getPubKeyPoint());
        this.btcPublicKeyCompressedBytes = this.btcPublicKey.getPubKey();
        this.rskPublicKeyCompressedBytes = this.rskPublicKey.getPubKey(true);
        this.rskPublicKeyUncompressedBytes = this.rskPublicKey.getPubKey();
        this.mstPublicKeyCompressedBytes = this.mstPublicKey.getPubKey(true);
        this.mstPublicKeyUncompressedBytes = this.mstPublicKey.getPubKey();
    }

    public enum KeyType {
        BTC("btc"),
        RSK("rsk"),
        MST("mst");

        private final String value;

        KeyType(String value) {
            this.value = value;
        }

        public String getValue() {
            return value;
        }

        public static KeyType byValue(String value) {
            return switch (value) {
                case "rsk" -> KeyType.RSK;
                case "mst" -> KeyType.MST;
                case "btc" -> KeyType.BTC;
                default ->
                    throw new IllegalArgumentException(String.format("Invalid value for FederationMember.KeyType: %s", StringUtils.trim(value)));
            };
        }
    }

    // To be removed when different keys per federation member feature is implemented. These are just helper
    // methods to make it easier w.r.t. compatibility with the current approach

    public static FederationMember getFederationMemberFromKey(BtcECKey pk) {
        ECKey ethKey = ECKey.fromPublicOnly(pk.getPubKey());
        return new FederationMember(pk, ethKey, ethKey);
    }

    public static List<FederationMember> getFederationMembersFromKeys(List<BtcECKey> pks) {
        return pks.stream().map(FederationMember::getFederationMemberFromKey).toList();
    }

    public BtcECKey getBtcPublicKey() {
        // Return a copy
        return BtcECKey.fromPublicOnly(btcPublicKey.getPubKeyPoint());
    }

    public ECKey getRskPublicKey() {
        // Return a copy
        return ECKey.fromPublicOnly(rskPublicKey.getPubKeyPoint());
    }

    public ECKey getMstPublicKey() {
        // Return a copy
        return ECKey.fromPublicOnly(mstPublicKey.getPubKeyPoint());
    }

    public byte[] getBtcPublicKeyBytes() {
        return btcPublicKeyCompressedBytes.clone();
    }

    public byte[] getPublicKeyBytes(KeyType keyType) {
        return switch (keyType) {
            case RSK -> rskPublicKeyCompressedBytes.clone();
            case MST -> mstPublicKeyCompressedBytes.clone();
            default -> btcPublicKeyCompressedBytes.clone();
        };
    }

    byte[] getBtcPublicKeyBytesInternal() {
        return btcPublicKeyCompressedBytes;
    }

    byte[] getRskPublicKeyUncompressedBytesInternal() {
        return rskPublicKeyUncompressedBytes;
    }

    byte[] getMstPublicKeyUncompressedBytesInternal() {
        return mstPublicKeyUncompressedBytes;
    }

    public ECKey getPublicKey(KeyType keyType) {
        return switch (keyType) {
            case RSK -> getRskPublicKey();
            case MST -> getMstPublicKey();
            default -> ECKey.fromPublicOnly(btcPublicKeyCompressedBytes);
        };
    }

    @Override
    public String toString() {
        return String.format(
            "<BTC-%s, RSK-%s, MST-%s> federation member",
            ByteUtil.toHexString(btcPublicKeyCompressedBytes),
            ByteUtil.toHexString(rskPublicKeyUncompressedBytes),
            ByteUtil.toHexString(mstPublicKeyUncompressedBytes)
        );
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (other == null || this.getClass() != other.getClass()) {
            return false;
        }

        FederationMember otherFederationMember = (FederationMember) other;

        return Arrays.equals(btcPublicKeyCompressedBytes, otherFederationMember.btcPublicKeyCompressedBytes) &&
                Arrays.equals(rskPublicKeyUncompressedBytes, otherFederationMember.rskPublicKeyUncompressedBytes) &&
                Arrays.equals(mstPublicKeyUncompressedBytes, otherFederationMember.mstPublicKeyUncompressedBytes);
    }

    @Override
    public int hashCode() {
        // Can use java.util.Objects.hash since both BtcECKey and ECKey have
        // well-defined hashCode(s).
        return Objects.hash(
            btcPublicKey,
            rskPublicKey,
            mstPublicKey
        );
    }

    public byte[] serialize() {
        byte[][] rlpElements = new byte[KEYS_QUANTITY][];
        rlpElements[BTC_KEY_INDEX] = RLP.encodeElement(btcPublicKeyCompressedBytes);
        rlpElements[RSK_KEY_INDEX] = RLP.encodeElement(rskPublicKeyCompressedBytes);
        rlpElements[MST_KEY_INDEX] = RLP.encodeElement(mstPublicKeyCompressedBytes);
        return RLP.encodeList(rlpElements);
    }

    public static FederationMember deserialize(byte[] data) {
        RLPList rlpList = (RLPList)RLP.decode2(data).get(0);
        if (rlpList.size() != KEYS_QUANTITY) {
            throw new RuntimeException(String.format(
                "Invalid serialized FederationMember. Expected %d elements but got %d", KEYS_QUANTITY, rlpList.size())
            );
        }

        byte[] btcKeyData = rlpList.get(BTC_KEY_INDEX).getRLPData();
        byte[] rskKeyData = rlpList.get(RSK_KEY_INDEX).getRLPData();
        byte[] mstKeyData = rlpList.get(MST_KEY_INDEX).getRLPData();

        BtcECKey btcKey = BtcECKey.fromPublicOnly(btcKeyData);
        ECKey rskKey = ECKey.fromPublicOnly(rskKeyData);
        ECKey mstKey = ECKey.fromPublicOnly(mstKeyData);

        return new FederationMember(btcKey, rskKey, mstKey);
    }
}
