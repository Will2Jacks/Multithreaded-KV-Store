#pragma once
#include <cstddef>
#include <vector>
#include <new>
#include <stdexcept>

// Per-shard Memory Manager (thread safety is guaranteed by the owning shard's rw_mutex)
class SlabManager 
{
    private:
        static constexpr size_t CHUNK_SIZE = 128; 
        
        char* memory_block;
        std::vector<void*> free_list;

    public:
        explicit SlabManager(size_t pool_size = 32 * 1024 * 1024) 
        {
            memory_block = static_cast<char*>(operator new(pool_size));
            size_t num_chunks = pool_size / CHUNK_SIZE;
            free_list.reserve(num_chunks);
            
            // Slice the block into fixed-size chunks and add to the free list
            for(size_t i = 0; i < num_chunks; ++i) 
            {
                free_list.push_back(memory_block + (i * CHUNK_SIZE));
            }
        }

        ~SlabManager() 
        {
            operator delete(memory_block);
        }

        // Prevent accidental copying (would double-free memory_block)
        SlabManager(const SlabManager&) = delete;
        SlabManager& operator=(const SlabManager&) = delete;

        void* allocate(size_t n) 
        {
            // If standard map nodes exceed chunk size, gracefully fallback to OS malloc
            if(n > CHUNK_SIZE) return operator new(n); 
            
            if(free_list.empty()) throw std::bad_alloc();
            
            void* ptr = free_list.back();
            free_list.pop_back();
            return ptr;
        }

        void deallocate(void* p, size_t n) 
        {
            if(n > CHUNK_SIZE) 
            {
                operator delete(p);
                return;
            }
            
            free_list.push_back(p);
        }
};

// The STL-compliant Allocator Template
template <typename T>
struct SlabAllocator {
    using value_type = T;
    SlabManager* manager;

    explicit SlabAllocator(SlabManager* mgr) noexcept : manager(mgr) {}
    template<typename U> SlabAllocator(const SlabAllocator<U>& other) noexcept : manager(other.manager) {}
    // needed for constructing instances of list_nodes of the list, from instances of strings

    T* allocate(std::size_t n) 
    {
        return static_cast<T*>(manager -> allocate(n * sizeof(T)));
    }

    void deallocate(T* p, std::size_t n) noexcept 
    {
        manager -> deallocate(p, n * sizeof(T));
    }

    // Required by C++ standard for custom allocators
    template<typename U> 
    bool operator==(const SlabAllocator<U>& other) const noexcept { return manager == other.manager; }

    template<typename U>
    bool operator!=(const SlabAllocator<U>& other) const noexcept { return manager != other.manager; }
};

/*
When operator== returns true (The O(1) Path):listA steals the pointers, leaving listB empty (size = 0, head/tail set to nullptr or sentinels). When listB goes out of scope, its destructor runs an empty loop (0 nodes to visit), so its deallocation is an instant no-op.

When operator== returns false (The Fallback Path):Because allocA cannot deallocate allocB's memory, listA is forced to allocate new nodes using allocA and copy/move the values across. When each list later destructs, listA deallocates its newly created nodes using allocA, and listB deallocates its original nodes using allocB.
*/