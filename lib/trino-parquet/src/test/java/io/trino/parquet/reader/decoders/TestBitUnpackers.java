/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.SplittableRandom;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorIntBitUnpackers.getVectorIntBitUnpacker;
import static io.trino.testing.DataProviders.cartesianProduct;
import static io.trino.testing.DataProviders.toDataProvider;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBitUnpackers
{
    @ParameterizedTest
    @MethodSource("length")
    public void testIntUnpackersUnpack(int length, IntUnpackerFamily family)
    {
        for (int i = 0; i < 500; i++) {
            long seed = (long) i * length;
            SplittableRandom random = new SplittableRandom(seed);
            for (int bitWidth = 0; bitWidth <= 32; bitWidth++) {
                ApacheParquetIntUnpacker parquetUnpacker = new ApacheParquetIntUnpacker(bitWidth);
                IntBitUnpacker optimizedUnpacker = family.create(bitWidth);

                // Every other buffer is a slice in the middle of a larger array, which unpackers may read past
                int padding = (i % 2) * 32;
                int dataSize = (bitWidth * length) / Byte.SIZE + 1;
                byte[] buffer = new byte[padding + dataSize + padding];
                random.nextBytes(buffer);
                // Some iterations unpack into the middle of the output, as the decoders do
                int outputOffset = (i % 3) * 5;

                int[] parquetUnpackerOutput = new int[outputOffset + length + 32];
                int[] optimizedUnpackerOutput = new int[outputOffset + length + 32];
                // Decoders reuse the output, so every value must be written, even at bit width 0, and nothing around the values
                Arrays.fill(parquetUnpackerOutput, -1);
                Arrays.fill(optimizedUnpackerOutput, -1);
                // The Parquet unpacker writes nothing at bit width 0
                Arrays.fill(parquetUnpackerOutput, outputOffset, outputOffset + length, 0);
                parquetUnpacker.unpack(parquetUnpackerOutput, outputOffset, asSliceStream(buffer, padding, dataSize), length);
                SimpleSliceInputStream optimizedUnpackerInput = asSliceStream(buffer, padding, dataSize);
                optimizedUnpacker.unpack(optimizedUnpackerOutput, outputOffset, optimizedUnpackerInput, length);

                int width = bitWidth;
                assertThat(optimizedUnpackerOutput)
                        .as(() -> "Error at bit width %d, random seed %d, buffer %s".formatted(width, seed, Arrays.toString(buffer)))
                        .isEqualTo(parquetUnpackerOutput);
                assertThat(optimizedUnpackerInput.getByteArrayOffset())
                        .as("Bytes read at bit width %d", bitWidth)
                        .isEqualTo(padding + bitWidth * length / Byte.SIZE);
            }
        }
    }

    @Test
    public void testVector128UnpackersTruncatedInput()
    {
        // On a corrupt run that claims more values than the input holds, the vector unpacker matches the scalar unpacker.
        // Scalar widths 1, 2, 4, and 8 decode the bytes that follow the input, and the other widths fail.
        int length = 64;
        for (int bitWidth = 1; bitWidth <= 32; bitWidth++) {
            byte[] buffer = new byte[bitWidth * length / Byte.SIZE + 64];
            new SplittableRandom(bitWidth).nextBytes(buffer);
            int truncatedSize = bitWidth * length / Byte.SIZE - 1;

            assertThat(unpackTruncated(getVector128IntBitUnpacker(bitWidth), buffer, truncatedSize, length))
                    .as("Bit width %d", bitWidth)
                    .isEqualTo(unpackTruncated(getIntBitUnpacker(bitWidth), buffer, truncatedSize, length));
        }
    }

    @Test
    public void testVector128UnpackersAtArrayEnd()
    {
        // The input ends 0 to 15 bytes before the end of its array
        for (int bitWidth = 1; bitWidth <= 20; bitWidth++) {
            for (int length : new int[] {8, 16, 24}) {
                int size = bitWidth * length / Byte.SIZE;
                for (int slack = 0; slack < 16; slack++) {
                    byte[] buffer = new byte[size + slack];
                    new SplittableRandom(bitWidth).nextBytes(buffer);
                    int[] expected = new int[length];
                    getIntBitUnpacker(bitWidth).unpack(expected, 0, asSliceStream(buffer, 0, size), length);
                    int[] actual = new int[length];
                    getVector128IntBitUnpacker(bitWidth).unpack(actual, 0, asSliceStream(buffer, 0, size), length);
                    assertThat(actual)
                            .as("Bit width %d, length %d, slack %d", bitWidth, length, slack)
                            .isEqualTo(expected);
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("deltaLength")
    public void testIntDeltaUnpack(int length)
    {
        for (int bitWidth = 0; bitWidth <= 32; bitWidth++) {
            SplittableRandom random = new SplittableRandom(123L * length * bitWidth);
            byte[] buffer = new byte[(bitWidth * length) / Byte.SIZE + 1];
            random.nextBytes(buffer);

            int[] parquetUnpackerOutput = new int[length + 1];
            int firstValue = random.nextInt();
            int minDelta = random.nextInt();
            parquetUnpackerOutput[0] = firstValue;
            ApacheParquetIntUnpacker parquetUnpacker = new ApacheParquetIntUnpacker(bitWidth);
            parquetUnpacker.unpackDelta(parquetUnpackerOutput, 1, asSliceStream(buffer), length, minDelta);

            for (boolean vectorized : new boolean[] {false, true}) {
                int[] optimizedUnpackerOutput = new int[length + 1];
                optimizedUnpackerOutput[0] = firstValue;
                DeltaPackingUtils.unpackDelta(optimizedUnpackerOutput, 1, length, asSliceStream(buffer), minDelta, (byte) bitWidth, vectorized);

                assertThat(optimizedUnpackerOutput)
                        .as("Error at bit width %d, vectorized %s", bitWidth, vectorized)
                        .isEqualTo(parquetUnpackerOutput);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("deltaLength")
    public void testLongDeltaUnpack(int length)
    {
        for (int bitWidth = 0; bitWidth <= 64; bitWidth++) {
            SplittableRandom random = new SplittableRandom(123L * length * bitWidth);
            byte[] buffer = new byte[(bitWidth * length) / Byte.SIZE + 1];
            random.nextBytes(buffer);

            long[] parquetUnpackerOutput = new long[length + 1];
            long firstValue = random.nextLong();
            long minDelta = random.nextLong();
            parquetUnpackerOutput[0] = firstValue;
            ApacheParquetLongUnpacker parquetUnpacker = new ApacheParquetLongUnpacker(bitWidth);
            parquetUnpacker.unpackDelta(parquetUnpackerOutput, 1, asSliceStream(buffer), length, minDelta);

            for (boolean vectorized : new boolean[] {false, true}) {
                long[] optimizedUnpackerOutput = new long[length + 1];
                optimizedUnpackerOutput[0] = firstValue;
                DeltaPackingUtils.unpackDelta(optimizedUnpackerOutput, 1, length, asSliceStream(buffer), minDelta, (byte) bitWidth, vectorized);

                assertThat(optimizedUnpackerOutput)
                        .as("Error at bit width %d, vectorized %s", bitWidth, vectorized)
                        .isEqualTo(parquetUnpackerOutput);
            }
        }
    }

    public static Object[][] length()
    {
        Object[][] families = Stream.of(IntUnpackerFamily.values())
                .collect(toDataProvider());
        return cartesianProduct(new Object[][] {{8}, {16}, {24}, {72}, {168}, {304}, {376}, {8192}}, families);
    }

    public static IntStream deltaLength()
    {
        return IntStream.of(8192, 32768);
    }

    private SimpleSliceInputStream asSliceStream(byte[] buffer)
    {
        return new SimpleSliceInputStream(Slices.wrappedBuffer(buffer));
    }

    private static SimpleSliceInputStream asSliceStream(byte[] buffer, int offset, int length)
    {
        return new SimpleSliceInputStream(Slices.wrappedBuffer(buffer, offset, length));
    }

    /// Returns the unpacked values, or the failure, so unpackers can be compared on truncated input
    private static String unpackTruncated(IntBitUnpacker unpacker, byte[] buffer, int truncatedSize, int length)
    {
        int[] output = new int[length];
        try {
            unpacker.unpack(output, 0, asSliceStream(buffer, 0, truncatedSize), length);
        }
        catch (IndexOutOfBoundsException e) {
            return "failed";
        }
        return Arrays.toString(output);
    }

    private enum IntUnpackerFamily
    {
        SCALAR {
            @Override
            IntBitUnpacker create(int bitWidth)
            {
                return getIntBitUnpacker(bitWidth);
            }
        },
        VECTOR_128 {
            @Override
            IntBitUnpacker create(int bitWidth)
            {
                return getVector128IntBitUnpacker(bitWidth);
            }
        },
        VECTOR_256 {
            @Override
            IntBitUnpacker create(int bitWidth)
            {
                return getVectorIntBitUnpacker(bitWidth);
            }
        };

        abstract IntBitUnpacker create(int bitWidth);
    }
}
