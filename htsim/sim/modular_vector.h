#ifndef MODULAR_VECTOR_H
#define MODULAR_VECTOR_H

#include <algorithm>
#include <cstddef>
#include <vector>

template <typename T, unsigned Size>
class ModularVector {
    // Size is a power of 2 (because of seqno wrap-around)
    // static_assert(!(Size & (Size - 1)));
    T buf[Size];

   public:
    ModularVector(T default_value) {
        for (uint i = 0; i < Size; i++) {
            buf[i] = default_value;
        }
    }
    T& operator[](unsigned idx) { return buf[idx & (Size - 1)]; }
};

// Same contents and indexing, but storage grows (by doubling) up to the highest slot used, so
// millions of short flows do not each hold Size elements. Growing invalidates references.
template <typename T, unsigned Size>
class GrowingModularVector {
    static_assert(Size && !(Size & (Size - 1)), "Size must be a power of 2");
    std::vector<T> buf;
    T fill;

   public:
    explicit GrowingModularVector(T default_value) : fill(default_value) {}
    T& operator[](unsigned idx) {
        idx &= Size - 1;
        if (idx >= buf.size()) {
            size_t capacity = buf.empty() ? 64 : buf.size();
            while (capacity <= idx) capacity *= 2;
            buf.resize(std::min<size_t>(capacity, Size), fill);
        }
        return buf[idx];
    }
    size_t allocated() const { return buf.size(); }
};

#endif
